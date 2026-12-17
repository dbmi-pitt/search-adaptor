"""
Query parsing and construction for the parameterized search endpoint,
/param-search/<entity_type>.

This module deliberately knows nothing about Flask or OpenSearch connections, so it
can be unit tested on its own.  The entity type from the URL path is the scope of the
search and always applies; the AND/OR list built from the query string only refines
results within that entity type.

Query string syntax
    AND         attr1=value1&attr2=value2
    OR          attr1=value1|attr1=value2|attr2=value3
    Range       attr=low..high   (inclusive; either end may be omitted)
    Command     produce-clt-manifest=true is a command, not a search.  It can be anywhere in the
                query string.  It is taken out, with the operator next to it, before the rest is
                read as the searches.  Between a '|' and a '&' it is ambiguous, and is refused.

An AND list and an OR list cannot be mixed, nested or grouped.

Every decision about a field (is it a number, a timestamp, a boolean; does it take a
'.keyword' suffix) comes from the index mapping, never from the field's name.  The mapping is
fetched per index, classified once, and cached.  An attribute that is not in the cached mapping
causes a refresh (at most once per attribute name per 30 seconds); if the attribute is still
absent, the search is rejected.  In the HuBMAP and SenNet entities mappings a
field mapped as 'long' is an epoch-millisecond timestamp; every other number is mapped
'float' (see the dynamic template 'map_every_numeric').  Dates are accepted only for 'long'
fields, where a bare integer is always the stored value itself (so a 'long' that is not a
timestamp, such as a file size, can still be searched with numbers).
"""
import logging
import re
import threading
import time
from datetime import date, datetime, timedelta, timezone
from math import isfinite
from typing import Callable, Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import unquote_plus

logger = logging.getLogger(__name__)

# Parameters which are commands rather than searches.  They can be anywhere in the query string, and are taken
# out of it (see _take_out_commands) before the rest is read as the searches.  What a command does is decided
# in param_search_index(), which reads it from ParsedSearch.commands.
CONTROL_PARAMETERS = frozenset({'produce-clt-manifest'})

RANGE_SEPARATOR = '..'
DEFAULT_CACHE_SECONDS = 3600
# An unrecognized attribute name refreshes the mapping, but the same name does not do so again
# until this many seconds have passed.  0 means always.
DEFAULT_MIN_REFRESH_SECONDS = 30

# Mapping types, and the kind of field each makes.  Anything else (date, ip, ...) is 'other':
# matched exactly on the field itself, and never ranged.
TIMESTAMP_TYPES = frozenset({'long'})
NUMERIC_TYPES = frozenset({'integer', 'short', 'byte', 'double', 'float', 'half_float', 'scaled_float'})

# A '|' may arrive literally or percent-encoded (browsers and Python requests encode it).
# Splitting must happen before percent-decoding, so a literal %26 (&) or %3D (=) in a
# value survives, while a '|' can never be part of a value.
_LIST_SEPARATOR = re.compile(r'\||%7[cC]')
_OPERATOR = re.compile(r'(&|\||%7[cC])')
_ASCII_LETTER = re.compile(r'[A-Za-z]')       # case_insensitive folds ASCII letters only
_PLAIN_INTEGER = re.compile(r'[+-]?\d+')
_BARE_DIGITS = re.compile(r'\d+')
_ISO_DATE = re.compile(r'\d{4}-\d{2}-\d{2}')
_UTC_DESIGNATOR = re.compile(r'[zZ]$')
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ONE_MS = timedelta(milliseconds=1)
_MS_PER_DAY = 24 * 60 * 60 * 1000


class ParamSearchError(ValueError):
    """The request cannot be turned into a query.  Callers should report this as HTTP 400."""


class ParamSearchUnprocessableContent(Exception):
    """
    A search returned as many hits as it was allowed, so more may have matched.  Callers should
    report this as HTTP 422.  It is deliberately not a ParamSearchError, so the handlers that
    turn a bad request into HTTP 400 can never catch it.
    """


class ParsedSearch(NamedTuple):
    operator: str                     # 'and' or 'or'
    terms: List[Tuple[str, str]]      # (attribute name, raw value), in request order
    commands: Dict[str, str]          # control parameters, e.g. produce-clt-manifest


class FieldSpec(NamedTuple):
    kind: str                         # 'text', 'keyword', 'numeric', 'timestamp', 'boolean' or 'other'
    query_field: str                  # the field to query, with '.keyword' appended only where it exists


####################################################################################################
## Parsing the query string
####################################################################################################

def _parse_piece(piece: str) -> Tuple[str, str]:
    if piece.strip() == '':
        raise ParamSearchError("An empty search was found. Check for a leading, trailing or doubled '|'.")
    name, _, value = piece.partition('=')
    name = unquote_plus(name).strip()
    value = unquote_plus(value).strip()
    if not name or not value:
        raise ParamSearchError(f"Search parameter '{name or piece}' needs a value, as in 'attribute=value'.")
    return name, value


def _take_out_commands(query_string: str) -> Tuple[str, Dict[str, str]]:
    """
    Take each command (see CONTROL_PARAMETERS) out of the query string, wherever it is, together with the operator
    next to it: the one before it, or the one after it when it comes first.  What is left is the searches.
    A command between two different operators is ambiguous, because it is not clear which of them should
    then join the searches on either side.
    """
    parts = _OPERATOR.split(query_string)                  # term, operator, term, operator, ..., term
    commands: Dict[str, str] = {}
    while True:
        index = next((i for i in range(0, len(parts), 2)
                      if unquote_plus(parts[i].partition('=')[0]).strip() in CONTROL_PARAMETERS), None)
        if index is None:
            return ''.join(parts), commands
        name, value = _parse_piece(parts[index])
        commands[name] = value
        if len(parts) == 1:
            parts = ['']
        elif index == 0:
            del parts[0:2]
        else:
            if index + 1 < len(parts) and (parts[index - 1] == '&') != (parts[index + 1] == '&'):
                raise ParamSearchError(f"'{name}' is a command, which is taken out of the request before the rest is read"
                                       f" as the searches.  Between a '|' and a '&' it is ambiguous which of them should"
                                       f" join the searches on either side.  Put the command first or last, or between"
                                       f" two '&' or two '|'.")
            del parts[index - 1:index + 1]


def parse_param_search_query(query_string) -> ParsedSearch:
    """
    Split a raw (still percent-encoded) query string into an AND or an OR list of searches, and the commands.
    """
    if isinstance(query_string, bytes):
        query_string = query_string.decode('utf-8', errors='replace')
    query_string, commands = _take_out_commands(query_string.lstrip('?'))
    segments = [s for s in query_string.split('&') if s != '']
    search_segments: List[List[Tuple[str, str]]] = [[_parse_piece(p) for p in _LIST_SEPARATOR.split(segment)]
                                                   for segment in segments]

    if not search_segments:
        return ParsedSearch('and', [], commands)

    if any(len(segment) > 1 for segment in search_segments):
        if len(search_segments) > 1:
            raise ParamSearchError("A search may combine its parameters with '&' (AND) or with '|' (OR),"
                                   " but not both. Grouping with parentheses is not supported.")
        return ParsedSearch('or', search_segments[0], commands)

    terms = [segment[0] for segment in search_segments]
    seen, duplicates = set(), set()
    for name, _ in terms:
        (duplicates if name in seen else seen).add(name)
    if duplicates:
        raise ParamSearchError(f"Attribute name(s) {', '.join(sorted(duplicates))} appear more than once in an"
                               f" AND ('&') search. Use '|' if either value should match.")
    return ParsedSearch('and', terms, commands)


####################################################################################################
## Field types from the index mapping
####################################################################################################

def _determine_spec(path: str, mapping_spec: dict) -> Optional[FieldSpec]:
    mapping_type = mapping_spec.get('type')
    if mapping_type in TIMESTAMP_TYPES:
        return FieldSpec('timestamp', path)
    if mapping_type in NUMERIC_TYPES:
        return FieldSpec('numeric', path)
    if mapping_type == 'boolean':
        return FieldSpec('boolean', path)
    if mapping_type == 'keyword':
        return FieldSpec('keyword', path)
    if mapping_type == 'text':
        has_keyword_subfield = mapping_spec.get('fields', {}).get('keyword', {}).get('type') == 'keyword'
        return FieldSpec('text', f"{path}.keyword" if has_keyword_subfield else path)
    if mapping_type is None or mapping_type in ('object', 'nested'):
        return None
    return FieldSpec('other', path)


def _collect_fields(properties: dict, prefix: str, fields: Dict[str, FieldSpec]) -> None:
    for name, mapping_spec in properties.items():
        path = f"{prefix}{name}"
        if 'properties' in mapping_spec:
            _collect_fields(mapping_spec['properties'], f"{path}.", fields)
        spec = _determine_spec(path, mapping_spec)
        if spec is not None:
            fields.setdefault(path, spec)


def parse_field_types(mapping_json: dict) -> Dict[str, FieldSpec]:
    """
    Classify every field in the JSON returned by OpenSearch's GET <index>/_mapping, giving
    {dotted.path: FieldSpec}.  A field absent from the result is not in the index mapping.
    """
    fields: Dict[str, FieldSpec] = {}
    for index_body in mapping_json.values():
        _collect_fields(index_body.get('mappings', {}).get('properties', {}), '', fields)
    return fields


class _CacheEntry:
    __slots__ = ('loaded_at', 'fields', 'misses')

    def __init__(self, loaded_at: float, fields: Dict[str, FieldSpec], misses: Dict[str, float]):
        self.loaded_at = loaded_at
        self.fields = fields
        self.misses = misses        # attribute name -> time of the mapping retrieval that looked for it


class FieldTypeCache:
    """
    Holds the classified fields of each index.  An index's entry is loaded when it is missing,
    reloaded once it is older than ttl_seconds, and reloaded when a search names an attribute
    that is not in it.

    The last case is limited per attribute name.  Each index keeps a dict of names that a
    retrieval has already looked for and not found, with the time of that retrieval.  When a
    search names an attribute that is not in the entry, dict items that are min_refresh_seconds
    old or older are dropped.  A name still in the dict is not looked for again (the search
    is rejected).  A name not in the dict is added, and the mapping is retrieved once for all
    such names.  So each distinct misspelling costs one retrieval per min_refresh_seconds, and a
    client cannot make every request retrieve the mapping.  0 means retrieve every time.

    If a reload fails, the previous entry stays in service and the failure is logged; if there
    is no previous entry the failure is raised.  Use the real OpenSearch index name as the key,
    so public and consortium indices never share an entry.
    """
    def __init__(self, ttl_seconds: float = DEFAULT_CACHE_SECONDS,
                 min_refresh_seconds: float = DEFAULT_MIN_REFRESH_SECONDS,
                 clock: Callable[[], float] = time.monotonic):
        self._ttl = ttl_seconds
        self._min_refresh = min_refresh_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: Dict[str, _CacheEntry] = {}

    def _reload(self, key: str, loader: Callable[[], dict], now: float,
                previous: Optional[_CacheEntry]) -> _CacheEntry:
        try:
            fields = parse_field_types(loader())
        except Exception:
            if previous is None:
                raise
            logger.exception(f"Unable to refresh the mapping of {key}. Continuing with the previous mapping.")
            return previous
        with self._lock:
            entry = _CacheEntry(now, fields, dict(previous.misses) if previous is not None else {})
            self._entries[key] = entry
        return entry

    def get(self, key: str, loader: Callable[[], dict], attribute_names=()) -> Dict[str, FieldSpec]:
        now = self._clock()
        with self._lock:
            entry = self._entries.get(key)
        retrieved = False
        if entry is None or now - entry.loaded_at >= self._ttl:
            entry, retrieved = self._reload(key, loader, now, entry), True

        missing = [name for name in dict.fromkeys(attribute_names) if name not in entry.fields]
        if not missing:
            return entry.fields
        with self._lock:
            entry.misses = {name: when for name, when in entry.misses.items() if now - when < self._min_refresh}
            unlooked = [name for name in missing if name not in entry.misses]
        if unlooked and not retrieved:
            entry, retrieved = self._reload(key, loader, now, entry), True
        if retrieved:
            with self._lock:
                for name in missing:
                    if name not in entry.fields:
                        entry.misses.setdefault(name, now)
        return entry.fields


####################################################################################################
## Values
####################################################################################################

def _parse_number(text: str, name: str, is_upper: bool = False):
    try:
        number = int(text) if _PLAIN_INTEGER.fullmatch(text) else float(text)
    except ValueError:
        raise ParamSearchError(f"'{text}' is not a number, which '{name}' requires.") from None
    if isinstance(number, float) and not isfinite(number):
        raise ParamSearchError(f"'{text}' is not a usable number for '{name}'.")
    return number


def _parse_timestamp(text: str, name: str, is_upper: bool = False) -> int:
    """
    The value to compare with a 'long' field.  A bare integer of any length is the stored value
    itself (epoch milliseconds for a timestamp, a byte count for a size), so 2024..2025 searches
    those literal values.  Otherwise an ISO 8601 date or date-time (UTC unless an offset is given)
    is converted to epoch milliseconds.  A date alone covers its whole day: it is the start of
    the day as a lower bound, and the last millisecond of the day as an upper bound.
    """
    if _BARE_DIGITS.fullmatch(text):
        return int(text)
    try:
        if _ISO_DATE.fullmatch(text):
            day = date.fromisoformat(text)
            start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
            return (start - _EPOCH) // _ONE_MS + (_MS_PER_DAY - 1 if is_upper else 0)
        moment = datetime.fromisoformat(_UTC_DESIGNATOR.sub('+00:00', text))
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return (moment - _EPOCH) // _ONE_MS
    except ValueError:
        raise ParamSearchError(f"'{text}' is not a date or time that '{name}' accepts. Use YYYY-MM-DD,"
                               f" an ISO 8601 date-time (encode '+' in an offset as %2B), or a whole"
                               f" number.") from None


def _parse_boolean(text: str, name: str) -> bool:
    if text.lower() in ('true', 'false'):
        return text.lower() == 'true'
    raise ParamSearchError(f"'{text}' is not 'true' or 'false', which '{name}' requires.")


####################################################################################################
## Building the query
####################################################################################################

def _range_clause(name: str, spec: FieldSpec, value: str) -> dict:
    parse = _parse_timestamp if spec.kind == 'timestamp' else _parse_number
    low_text, _, high_text = (part.strip() for part in value.partition(RANGE_SEPARATOR))
    if not low_text and not high_text:
        raise ParamSearchError(f"The range for '{name}' needs a low end, a high end, or both.")
    low = parse(low_text, name, False) if low_text else None
    high = parse(high_text, name, True) if high_text else None
    if low is not None and high is not None and low > high:
        raise ParamSearchError(f"The range for '{name}' starts after it ends.")
    bounds = {}
    if low is not None:
        bounds['gte'] = low
    if high is not None:
        bounds['lte'] = high
    return {'range': {spec.query_field: bounds}}


def _exact_timestamp_clause(name: str, spec: FieldSpec, value: str) -> dict:
    # A date means its whole UTC day, wherever it appears.  A date-time or epoch milliseconds
    # value means that instant.
    if _ISO_DATE.fullmatch(value):
        return {'range': {spec.query_field: {'gte': _parse_timestamp(value, name, False),
                                             'lte': _parse_timestamp(value, name, True)}}}
    return {'term': {spec.query_field: _parse_timestamp(value, name)}}


def _clause(name: str, value: str, spec: Optional[FieldSpec]) -> dict:
    if spec is None:
        raise ParamSearchError(f"'{name}' is not a searchable attribute. Check its spelling: names are case"
                               f" sensitive, and nested names use dots, as in origin_samples.organ.")
    if RANGE_SEPARATOR in value:
        if spec.kind not in ('numeric', 'timestamp'):
            raise ParamSearchError(f"'{name}' does not support ranges. Ranges apply only to numeric and"
                                   f" timestamp fields.")
        return _range_clause(name, spec, value)
    if spec.kind == 'numeric':
        return {'term': {spec.query_field: _parse_number(value, name)}}
    if spec.kind == 'timestamp':
        return _exact_timestamp_clause(name, spec, value)
    if spec.kind == 'boolean':
        return {'term': {spec.query_field: _parse_boolean(value, name)}}
    return _string_clause(name, value, spec)


def _string_clause(name: str, value: str, spec: FieldSpec) -> dict:
    """
    A match of a string.  A keyword field (a keyword-typed attribute, or the .keyword subfield of a text attribute) is
    matched whole and without regard to the case of the value, so status=qa finds the documents whose status is QA.
    The option case_insensitive is only supported for string fields, so it is used only where the field queried is a
    keyword field, and only when the value has an ASCII letter, because the option makes a query that is dearer than the
    lookup of one term.  A text field with no keyword subfield is analyzed, which ignores case already, and any other
    type of field is queried as it was before.
    """
    if spec.kind == 'keyword' or (spec.kind == 'text' and spec.query_field != name):
        if _ASCII_LETTER.search(value) is None:
            # nothing in the value has a case, so a plain lookup of the exact term finds the same documents, and is cheaper
            # than the automaton that a case insensitive term query makes
            return {'term': {spec.query_field: value}}
        return {'term': {spec.query_field: {'value': value, 'case_insensitive': True}}}
    return {'match_phrase': {spec.query_field: value}}


def raise_if_hit_cap_reached(opensearch_json, query_size: int) -> None:
    """
    Raise ParamSearchUnprocessableContent when the OpenSearch response holds exactly as many
    hits as the query asked for.  This cannot tell a search with more matches from one with
    exactly query_size matches, and refuses both.
    """
    hits = ((opensearch_json or {}).get('hits') or {}).get('hits') or []
    if len(hits) >= query_size:
        raise ParamSearchUnprocessableContent(f"The search returned {len(hits)} hits, the most it may return.")


def build_param_search_query(entity_type: Optional[str], parsed: ParsedSearch,
                             field_types: Dict[str, FieldSpec],
                             query_size: int = 500) -> dict:
    """
    The entity type always scopes the search.  The AND list is added beside it in 'must';
    an OR list becomes one nested 'should' group, so it can never widen the scope.
    """
    must = []
    if entity_type:
        must.append({'match_phrase': {'entity_type': entity_type}})
    clauses = [_clause(name, value, field_types.get(name)) for name, value in parsed.terms]
    if parsed.operator == 'or':
        must.append({'bool': {'should': clauses, 'minimum_should_match': 1}})
    else:
        must.extend(clauses)
    return {'size': query_size, 'query': {'bool': {'must': must}}}
