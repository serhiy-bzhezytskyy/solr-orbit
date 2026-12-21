# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""A PPL query of OpenSearch's SQL plugin, written as a statement of Solr's SQL handler.

PPL is a pipe of commands (``source = idx | where ... | stats ... by ... | sort ... | head N``). The part of it that Solr's SQL
handler can say is a selection, a grouping with ``count``, ``sum``, ``min``, ``max``, ``avg`` and distinct count, a sort and a limit.
Anything else (``eval``, ``join``, ``span``, a function call in an aggregate or in a group key) is refused with the reason, and the
operation stays out of the conversion.

Conventions that Solr's SQL needs and PPL does not have:

* a field named ``@...`` in a selection, a sort or an aggregate is refused: Solr's ``fl`` fails on a list that starts with such a name;
* a selection of every field is refused, since ``SELECT *`` fails on a schema with fields the handler cannot export;
* an empty string is not indexed, so ``field != ''`` is ``field IS NOT NULL``;
* an unaliased ``count()`` of a grouping is aliased ``c``, since the handler sorts by a named column;
* ``AVG`` of a column of an integer type is cast to ``DOUBLE``, otherwise the handler returns the integer part;
* a selection without ``head`` is limited to 100000 rows, as the handler needs a limit; a grouping without ``head`` has none in the default mode, since PPL returns every group, and 100000 in ``map_reduce``, which would otherwise return 100 groups;
* ``head N from M`` is ``OFFSET M FETCH NEXT N ROWS ONLY``;
* a grouping by two fields or more, or sorted by a count and a field, runs with ``aggregationMode=map_reduce``: in the default ``facet`` mode the
  handler silently drops the documents that lack one of the fields, and refuses a sort on a count and a field. ``map_reduce`` fails on a
  group key of an integer type (``java.lang.Integer cannot be cast to java.lang.Long``), so a grouping by two fields one of which is of an integer type stays in ``facet`` mode, unless it sorts by several keys, which only
  ``map_reduce`` takes, and such a grouping that sorts by several keys is refused, since neither mode runs it;
* a grouped ``COUNT(DISTINCT)`` with no ``WHERE`` gets ``WHERE <first group field> IS NOT NULL``, which every document that is grouped satisfies:
  the handler refuses the statement without a ``WHERE``.
"""

import re
from urllib.parse import quote_plus

from .field import normalize_field_name


class PplUntranslatable(ValueError):
    """A PPL query that has no statement in Solr's SQL, with the reason."""


_TOKEN = re.compile(r"""\s*(?:(?P<tick>`[^`]*`)|(?P<str>'(?:[^'\\]|\\.)*')|(?P<num>-?\d+(?:\.\d+)?)|(?P<id>[A-Za-z_@][\w.@]*)"""
                    r"""|(?P<op><=|>=|!=|<>|=|<|>|\(|\)|,|\*|\+|-|/))""")
_BARE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_RESERVED = {"count", "sum", "min", "max", "avg", "by", "group", "order", "limit", "select", "from", "where", "date", "time", "timestamp"}
_JINJA = re.compile(r"\{\{.*?\}\}")


def _tokens(text):
    out, pos = [], 0
    text = text.strip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise PplUntranslatable("cannot read '%s' of the PPL query" % text[pos:pos + 20])
        pos = m.end()
        kind = m.lastgroup
        out.append((kind, m.group(kind)))
    return out


def _split_top(text, sep):
    parts, depth, quote, cur = [], 0, None, ""
    for ch in text:
        if quote:
            cur += ch
            if ch == quote:
                quote = None
            continue
        if ch in "'`":
            quote = ch
        elif ch in "(":
            depth += 1
        elif ch in ")":
            depth -= 1
        elif ch == sep and depth == 0:
            parts.append(cur)
            cur = ""
            continue
        cur += ch
    parts.append(cur)
    return parts


def _column(name):
    name = normalize_field_name(name.strip("`"))
    return name if _BARE.match(name) and name.lower() not in _RESERVED else "`%s`" % name


def _literal(text):
    """A string literal: a timestamp written ``YYYY-MM-DD HH:MM:SS`` is written the way Solr reads a date."""
    body = text[1:-1]
    if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", body):
        body = body.replace(" ", "T") + "Z"
    return "'%s'" % body


class _Conditions:
    def __init__(self, text):
        self.t, self.i = _tokens(text), 0

    def _peek(self, n=0):
        return self.t[self.i + n] if self.i + n < len(self.t) else (None, None)

    def _take(self):
        tok = self.t[self.i]
        self.i += 1
        return tok

    def parse(self):
        out = self._or()
        if self.i != len(self.t):
            raise PplUntranslatable("cannot read the condition after '%s'" % self.t[self.i][1])
        return out

    def _or(self):
        parts = [self._and()]
        while self._peek() == ("id", "or"):
            self._take()
            parts.append(self._and())
        return parts[0] if len(parts) == 1 else "(" + " OR ".join(parts) + ")"

    def _and(self):
        parts = [self._not()]
        while self._peek() == ("id", "and"):
            self._take()
            parts.append(self._not())
        return " AND ".join(parts)

    def _not(self):
        if self._peek() == ("id", "not"):
            self._take()
            inner = self._atom()
            if " LIKE " in inner:
                return inner.replace(" LIKE ", " NOT LIKE ", 1)
            return "NOT " + inner
        return self._atom()

    def _operand(self):
        kind, value = self._take()
        if kind in ("tick", "id"):
            if self._peek() == ("op", "("):
                raise PplUntranslatable("the function '%s' in a condition has no form in Solr's SQL here" % value)
            return _column(value), "col"
        if kind == "num":
            return value, "num"
        if kind == "str":
            return _literal(value), "str"
        raise PplUntranslatable("cannot read '%s' in a condition" % value)

    def _atom(self):
        if self._peek() == ("op", "("):
            self._take()
            inner = self._or()
            if self._take() != ("op", ")"):
                raise PplUntranslatable("an unclosed parenthesis in a condition")
            return "(" + inner + ")" if " OR " in inner else inner
        if self._peek() == ("id", "like") and self._peek(1) == ("op", "("):
            self._take(), self._take()
            field, _ = self._operand()
            if self._take() != ("op", ","):
                raise PplUntranslatable("like() takes a field and a pattern")
            pattern, _ = self._operand()
            if self._take() != ("op", ")"):
                raise PplUntranslatable("an unclosed like()")
            return "%s LIKE %s" % (field, pattern)
        left, _ = self._operand()
        if self._peek() == ("id", "in"):
            self._take()
            if self._take() != ("op", "("):
                raise PplUntranslatable("in takes a list")
            values = []
            while True:
                value, _ = self._operand()
                values.append(value)
                kind, sep = self._take()
                if sep == ")":
                    break
                if sep != ",":
                    raise PplUntranslatable("cannot read the list of in")
            return "%s IN (%s)" % (left, ", ".join(values))
        kind, op = self._take()
        if kind != "op" or op not in ("=", "!=", "<>", "<", "<=", ">", ">="):
            raise PplUntranslatable("cannot read the comparison '%s'" % op)
        right, right_kind = self._operand()
        if right == "''":
            if op in ("!=", "<>"):
                return "%s IS NOT NULL" % left  # an empty string is not indexed
            raise PplUntranslatable("a comparison with the empty string other than != has no form here")
        return "%s %s %s" % (left, "<>" if op == "!=" else op, right)


_AGG = re.compile(r"\s*(?P<fn>[a-z_]+)\s*\(\s*(?P<arg>[^()]*?)\s*\)\s*(?:as\s+(?P<alias>`[^`]+`|\w+))?\s*\Z", re.I)


def _plain_name(name):
    return name.strip().strip("`")


def to_sql(query, integer_fields=()):
    """The Solr SQL statement for *query*, with the collection as written in the query, or raise PplUntranslatable.

    *integer_fields* are the names of the fields of an integer type that is not long: ``AVG`` over one is cast to DOUBLE.
    Returns (sql, collection) where the collection is a plain name or a Jinja2 expression.
    """
    jinja = []

    def stash(m):
        jinja.append(m.group(0))
        return "JJ%dJJ" % (len(jinja) - 1)

    text = _JINJA.sub(stash, query)
    if re.search(r"\{%|__J_\d+__", text):
        raise PplUntranslatable("the query holds a Jinja2 condition")
    stages = [s.strip() for s in _split_top(text, "|")]
    head = re.fullmatch(r"source\s*=\s*(\S+)", stages[0])
    if not head:
        raise PplUntranslatable("the query does not start with 'source = <index>'")
    collection = head.group(1)
    where, group, aggs, fields, sort, limit, offset = [], [], None, None, [], None, None
    aliases = {}
    for stage in stages[1:]:
        word, _, rest = stage.partition(" ")
        word, rest = word.lower(), rest.strip()
        if word == "where":
            where.append(_Conditions(rest).parse())
        elif word == "stats":
            if aggs is not None:
                raise PplUntranslatable("a second stats")
            body, by = rest, ""
            parts = re.split(r"\s+by\s+", rest, maxsplit=1, flags=re.I)
            if len(parts) == 2:
                body, by = parts
            aggs = []
            for item in _split_top(body, ","):
                m = _AGG.match(item)
                if not m:
                    raise PplUntranslatable("the aggregate '%s' has no form in Solr's SQL" % item.strip())
                fn, arg, alias = m.group("fn").lower(), m.group("arg"), m.group("alias")
                if alias:
                    alias = _plain_name(alias)
                if not re.fullmatch(r"`[^`]+`|[A-Za-z_@][\w.@]*|\*|", arg):
                    raise PplUntranslatable("the aggregate '%s' takes an expression, not a field" % item.strip())
                col = _column(arg) if arg and arg != "*" else None
                if fn == "count":
                    expr = "COUNT(*)" if col is None else "COUNT(%s)" % col
                elif fn in ("dc", "distinct_count") and col:
                    expr = "COUNT(DISTINCT %s)" % col
                elif fn in ("sum", "min", "max") and col:
                    expr = "%s(%s)" % (fn.upper(), col)
                elif fn == "avg" and col:
                    expr = "AVG(CAST(%s AS DOUBLE))" % col if _plain_name(arg) in integer_fields else "AVG(%s)" % col
                else:
                    raise PplUntranslatable("the aggregate '%s' has no form in Solr's SQL" % item.strip())
                aggs.append([fn, expr, alias])
            if by.strip():
                for g in _split_top(by, ","):
                    g = g.strip()
                    if not re.fullmatch(r"`[^`]+`|[A-Za-z_@][\w.@]*", g):
                        raise PplUntranslatable("the group key '%s' is an expression" % g)
                    group.append(_column(g))
        elif word == "sort":
            for item in _split_top(rest, ","):
                m = re.fullmatch(r"\s*([+-]?)\s*(`[^`]+`|[A-Za-z_@][\w.@]*)\s*", item)
                if not m:
                    raise PplUntranslatable("the sort key '%s' is an expression" % item.strip())
                sort.append((m.group(2), m.group(1) == "-"))
        elif word == "head":
            m = re.fullmatch(r"(\d+)(?:\s+from\s+(\d+))?", rest)
            if not m:
                raise PplUntranslatable("cannot read 'head %s'" % rest)
            limit, offset = int(m.group(1)), (int(m.group(2)) if m.group(2) else None)
        elif word == "fields":
            fields = [_column(f.strip()) for f in rest.split(",")]
            if any(not re.fullmatch(r"`[^`]+`|[A-Za-z_@][\w.@]*", f.strip()) for f in rest.split(",")):
                raise PplUntranslatable("fields takes names only")
        else:
            raise PplUntranslatable("the PPL command '%s' has no form in Solr's SQL here" % word)

    if aggs is not None:
        select = list(group)
        for fn, expr, alias in aggs:
            if alias is None and fn == "count" and expr == "COUNT(*)" and group:
                alias = "c"
            if alias:
                aliases[alias] = alias
                if fn == "count" and expr == "COUNT(*)":
                    aliases["count()"] = alias
                expr = "%s AS %s" % (expr, _column(alias))
            select.append(expr)
        if aggs and group is not None and not aggs:
            raise PplUntranslatable("stats without aggregates")
    else:
        if not fields:
            # the handler's SELECT * asks for every stored field and fails on a schema whose fields it cannot all export (big5, elb_logs)
            raise PplUntranslatable("a selection of every field has no stable form in Solr's SQL: name the fields")
        select = fields
    order = []
    for name, desc in sort:
        plain = _plain_name(name)
        key = _column(aliases[plain]) if plain in aliases else _column(name)
        order.append(key + (" DESC" if desc else " ASC" if len(sort) > 1 else ""))
    used = [e for e in select if e != "*"] + [k for k, _ in sort]
    if any(re.search(r"(?<![\w`])`?@", str(e)) for e in used):
        # Solr's fl parameter fails on a field list that starts with a field named @...: 'Error parsing fieldname: Expected identifier at
        # pos 0' (reproduced with a streaming expression and /select, without SQL). The handler puts a sorted or aggregated field first.
        raise PplUntranslatable("a field whose name starts with @ in the selection, a sort or an aggregate: Solr's fl parameter cannot "
                                "start with it")
    if group and not where and any(expr.startswith("COUNT(DISTINCT") for _, expr, _ in (aggs or [])):
        where.append("%s IS NOT NULL" % group[0])
    sql = "SELECT %s FROM %s" % (", ".join(select), "JJ_COLLECTION")
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group:
        sql += " GROUP BY " + ", ".join(group)
    if order:
        sql += " ORDER BY " + ", ".join(order)
    if offset is not None:
        sql += " OFFSET %d FETCH NEXT %d ROWS ONLY" % (offset, limit)
    elif limit is not None:
        sql += " LIMIT %d" % limit
    elif aggs is None:
        sql += " LIMIT 100000"
    keys = [_plain_name(g) for g in group]
    if group and len(sort) > 1 and any(k in integer_fields for k in keys):
        # facet mode refuses a sort on several keys, and map_reduce throws 'cannot be cast to java.lang.Long' on a key of an integer type
        raise PplUntranslatable("a grouping by a field of an integer type sorted by several keys has no mode that Solr's SQL runs "
                                "(facet refuses the sort, map_reduce fails on the key)")
    # a sort on several keys is refused in facet mode, so there it is map_reduce

    mode = "map_reduce" if group and (len(sort) > 1 or (len(group) > 1 and not any(k in integer_fields for k in keys))) else None
    if mode and limit is None and offset is None:
        # map_reduce returns 100 rows of a grouping that has no LIMIT, silently: 9,306 groups came back as 100
        sql += " LIMIT 100000"
    return sql, collection, jinja, mode, offset is not None and bool(group)


def statement(query, integer_fields=()):
    """(collection expression as Jinja2 text, SQL text) for a PPL query."""
    sql, collection, jinja, _mode, _dropped = to_sql(query, integer_fields)
    m = re.fullmatch(r"JJ(\d+)JJ", collection)
    if m:
        collection = jinja[int(m.group(1))].replace("index_name", "collection_name")
    else:
        collection = "{{ collection_name | default('%s') }}" % collection
    return collection, sql.replace("JJ_COLLECTION", "JJCOLLJJ")


def request(query, integer_fields=()):
    """(the ``/solr/<collection>/sql?stmt=...`` path of the raw request, a note or None) for a PPL query."""
    sql, collection, jinja, mode, offset_on_group = to_sql(query, integer_fields)
    collection, sql = statement(query, integer_fields)
    path = "/solr/%s/sql?stmt=%s" % (collection, quote_plus(sql).replace("JJCOLLJJ", collection))
    if mode:
        path += "&aggregationMode=" + mode
    note = None
    if offset_on_group:
        note = ("Solr 10.1.0 drops OFFSET on an aggregation without an error, so until that is fixed this request returns the first page "
                "instead of the page that starts at the offset; with the defect fixed the same statement returns the OpenSearch page.")
    return path, note


def path(query, integer_fields=()):
    """The path of the raw request for a PPL query."""
    return request(query, integer_fields)[0]
