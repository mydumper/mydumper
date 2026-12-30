#!/usr/bin/env python3
"""Translates the ClickHouse statements of a mydumper schema file into MySQL.

Used by test/adapt_backup_to_target.sh for a backup taken from ClickHouse
(source clickhouse:<version>): reads a schema file on stdin, writes it on
stdout. The statements are separated by ";\\n", as in every mydumper file.

  CREATE DATABASE db ENGINE = ...   CREATE DATABASE IF NOT EXISTS `db`
  CREATE TABLE db.t (...) ENGINE... CREATE TABLE `t` (...) with MySQL types;
                                    the PRIMARY KEY, or else the ORDER BY, of
                                    ClickHouse is a plain KEY, as ClickHouse
                                    does not make it unique
  CREATE [MATERIALIZED] VIEW,       removed: in the SQL of ClickHouse
  CREATE DICTIONARY
  anything else                     kept (the /*!...*/ SET headers)

With --to-clickhouse, for a backup restored into ClickHouse again, the tables
and databases keep their ClickHouse definition: the names are quoted, as
myloader needs, and the tables lose their database, so that they can be
restored into another one (-B).

In a table, the MATERIALIZED, ALIAS and EPHEMERAL columns are left out, as
SELECT * does not return them, and so are the INDEX, PROJECTION and
CONSTRAINT lines, the defaults, codecs, comments, TTL and table settings.
"""
import re
import sys

INTEGERS = {
    'Int8': 'tinyint', 'Int16': 'smallint', 'Int32': 'int', 'Int64': 'bigint',
    'UInt8': 'tinyint unsigned', 'UInt16': 'smallint unsigned',
    'UInt32': 'int unsigned', 'UInt64': 'bigint unsigned',
    # Wider than BIGINT: DECIMAL holds up to 65 digits
    'Int128': 'decimal(39,0)', 'UInt128': 'decimal(39,0) unsigned',
    'Int256': 'varchar(80)', 'UInt256': 'varchar(80)',
}
# Kept as their text, which is not always JSON (Map, Tuple)
TEXT_TYPES = {'Array', 'Map', 'Tuple', 'Nested', 'JSON', 'Object', 'Variant',
              'Dynamic', 'Point', 'Ring', 'LineString', 'MultiLineString',
              'Polygon', 'MultiPolygon'}


def split_top(text, separator=','):
    """Splits text on separator outside quotes and parentheses."""
    parts, depth, quote, current, i = [], 0, None, [], 0
    while i < len(text):
        c = text[i]
        if quote:
            current.append(c)
            if c == '\\' and i + 1 < len(text):
                current.append(text[i + 1])
                i += 1
            elif c == quote:
                quote = None
        elif c in '\'"`':
            quote = c
            current.append(c)
        elif c == '(':
            depth += 1
            current.append(c)
        elif c == ')':
            depth -= 1
            current.append(c)
        elif c == separator and depth == 0:
            parts.append(''.join(current))
            current = []
        else:
            current.append(c)
        i += 1
    if ''.join(current).strip():
        parts.append(''.join(current))
    return [p.strip() for p in parts]


def type_args(text):
    """'Decimal(10, 2)' -> ('Decimal', ['10', '2']); 'String' -> ('String', None)"""
    m = re.match(r'(\w+)\s*(\((.*)\))?$', text.strip(), re.S)
    if not m:
        return text.strip(), None
    return m.group(1), (split_top(m.group(3)) if m.group(2) is not None else None)


def mysql_type(clickhouse):
    """(MySQL type, nullable) of a ClickHouse type"""
    name, args = type_args(clickhouse)
    if name == 'Nullable':
        return mysql_type(args[0])[0], True
    if name == 'LowCardinality':
        return mysql_type(args[0])
    if name in INTEGERS:
        return INTEGERS[name], False
    if name in ('Float32', 'BFloat16'):
        return 'float', False
    if name == 'Float64':
        return 'double', False
    if name == 'Bool':
        return 'tinyint(1)', False
    if name in ('Decimal', 'Decimal32', 'Decimal64', 'Decimal128', 'Decimal256'):
        if name == 'Decimal':
            precision, scale = int(args[0]), int(args[1]) if len(args) > 1 else 0
        else:
            precision = {'Decimal32': 9, 'Decimal64': 18, 'Decimal128': 38, 'Decimal256': 76}[name]
            scale = int(args[0])
        if precision > 65:
            return 'varchar(80)', False
        return 'decimal(%d,%d)' % (precision, scale), False
    if name in ('Date', 'Date32'):
        return 'date', False
    if name == 'DateTime':
        return 'datetime', False
    if name == 'DateTime64':
        return 'datetime(%d)' % min(int(args[0]), 6), False
    if name in ('Time', 'Time64'):
        return 'time', False
    if name == 'UUID':
        return 'char(36)', False
    if name == 'IPv4':
        return 'varchar(15)', False
    if name == 'IPv6':
        return 'varchar(39)', False
    if name == 'FixedString':
        size = int(args[0])
        return ('binary(%d)' % size if size <= 255 else 'varbinary(%d)' % size), False
    if name in ('Enum8', 'Enum16', 'Enum'):
        # 'name' = value: MySQL numbers the values from 1 in their order
        values = []
        for item in args:
            m = re.match(r"('(?:[^'\\]|\\.)*')", item)
            values.append(m.group(1) if m else "'%s'" % item)
        return 'enum(%s)' % ','.join(values), False
    if name in TEXT_TYPES:
        return 'longtext', False
    # String and anything else: bytes, as ClickHouse strings are
    return 'longblob', False


def quote(name):
    return '`' + name.replace('`', '``') + '`'


def unquote(name):
    name = name.strip()
    if len(name) >= 2 and name[0] == name[-1] and name[0] in '`"':
        return name[1:-1].replace('\\' + name[0], name[0]).replace(name[0] * 2, name[0])
    return name


def object_name(text):
    """The name of db.t, `db`.`t` or t, without the database"""
    parts = re.findall(r'`(?:[^`\\]|\\.)*`|"(?:[^"\\]|\\.)*"|[^.\s]+', text.strip())
    return unquote(parts[-1])


def key_columns(expression):
    """The column names of an ORDER BY / PRIMARY KEY expression, or None when
    it holds anything but plain columns (functions)"""
    expression = expression.strip()
    if expression.startswith('(') and expression.endswith(')'):
        expression = expression[1:-1]
    if expression in ('', 'tuple()'):
        return []
    columns = []
    for item in split_top(expression):
        if not re.match(r'^(`(?:[^`\\]|\\.)*`|"(?:[^"\\]|\\.)*"|\w+)$', item):
            return None
        columns.append(unquote(item))
    return columns


def translate_table(statement):
    m = re.match(r'CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?(.+?)\s*\(', statement, re.S | re.I)
    if not m:
        return statement
    name = object_name(m.group(2))
    # The column list: from the first ( to its closing )
    start = m.end() - 1
    depth, quote_char, end = 0, None, None
    for i in range(start, len(statement)):
        c = statement[i]
        if quote_char:
            if c == '\\':
                continue
            if c == quote_char and statement[i - 1] != '\\':
                quote_char = None
        elif c in '\'"`':
            quote_char = c
        elif c == '(':
            depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0:
                end = i
                break
    if end is None:
        return statement
    columns, types = [], {}
    for item in split_top(statement[start + 1:end]):
        item = ' '.join(item.split())
        if not item.startswith(('`', '"')):
            continue  # INDEX, PROJECTION, CONSTRAINT
        m = re.match(r'(`(?:[^`\\]|\\.)*`|"(?:[^"\\]|\\.)*")\s+(.*)$', item)
        column, rest = unquote(m.group(1)), m.group(2)
        # The type: a name with its arguments
        t = re.match(r'\w+', rest)
        i = t.end()
        if i < len(rest) and rest[i] == '(':
            depth = 0
            for j in range(i, len(rest)):
                if rest[j] == '(':
                    depth += 1
                elif rest[j] == ')':
                    depth -= 1
                    if depth == 0:
                        i = j + 1
                        break
        attributes = rest[i:].split()
        if attributes and attributes[0].upper() in ('MATERIALIZED', 'ALIAS', 'EPHEMERAL'):
            continue
        sql_type, nullable = mysql_type(rest[:i])
        types[column] = sql_type
        columns.append('  %s %s %s' % (quote(column), sql_type, 'NULL' if nullable else 'NOT NULL'))
    tail = statement[end + 1:]
    key = None
    for clause in ('PRIMARY KEY', 'ORDER BY'):
        m = re.search(r'^\s*' + clause + r'\s+(.+)$', tail, re.M)
        if m:
            key = key_columns(m.group(1))
            break
    if key:
        # Text and blob columns need a prefix length in an index
        parts = [quote(c) + ('(255)' if re.search(r'blob|text', types.get(c, '')) else '') for c in key]
        columns.append('  KEY `clickhouse_key` (%s)' % ','.join(parts))
    return 'CREATE TABLE %s (\n%s\n)' % (quote(name), ',\n'.join(columns))


def requalify(statement):
    """The ClickHouse CREATE DATABASE or CREATE TABLE that myloader restores
    into ClickHouse: only the name changes"""
    m = re.match(r'CREATE\s+DATABASE\s+(IF\s+NOT\s+EXISTS\s+)?(`(?:[^`\\]|\\.)*`|\S+)', statement, re.I)
    if m:
        return 'CREATE DATABASE IF NOT EXISTS %s%s' % (quote(unquote(m.group(2))), statement[m.end():])
    m = re.match(r'CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?(.+?)\s*\(', statement, re.S | re.I)
    if m:
        return 'CREATE TABLE %s\n%s' % (quote(object_name(m.group(2))), statement[m.end() - 1:])
    return statement


def translate(statement, to_clickhouse=False):
    body = statement.strip()
    upper = body.upper()
    if to_clickhouse and upper.startswith(('CREATE DATABASE', 'CREATE TABLE')):
        return requalify(body)
    if upper.startswith('CREATE DATABASE'):
        m = re.match(r'CREATE\s+DATABASE\s+(IF\s+NOT\s+EXISTS\s+)?(\S+)', body, re.I)
        return 'CREATE DATABASE IF NOT EXISTS %s' % quote(unquote(m.group(2)))
    if upper.startswith('CREATE TABLE'):
        return translate_table(body)
    if re.match(r'CREATE\s+(OR\s+REPLACE\s+)?(MATERIALIZED\s+VIEW|VIEW|DICTIONARY|LIVE\s+VIEW|WINDOW\s+VIEW)', upper):
        return None
    return statement


def main():
    to_clickhouse = '--to-clickhouse' in sys.argv[1:]
    content = sys.stdin.read()
    out = []
    for statement in content.split(';\n'):
        if not statement.strip():
            continue
        translated = translate(statement, to_clickhouse)
        if translated is not None:
            out.append(translated.strip('\n') + ';\n')
    sys.stdout.write(''.join(out))


if __name__ == '__main__':
    main()
