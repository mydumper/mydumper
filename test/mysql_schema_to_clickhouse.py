#!/usr/bin/env python3
"""Translates the MySQL statements of a mydumper schema file into ClickHouse.

Used by test/adapt_backup_to_target.sh for a backup restored into ClickHouse
(target clickhouse:<version>) by myloader, through the MySQL protocol port of
ClickHouse: reads a schema file on stdin, writes it on stdout. The statements
are separated by ";\\n", as in every mydumper file.

  CREATE TABLE `t` (...) ENGINE=... CREATE TABLE `t` (...) ENGINE = MergeTree
                                    ORDER BY the primary key, or tuple()
  CREATE DATABASE /*!32312 IF NOT   CREATE DATABASE IF NOT EXISTS `db`, as
  EXISTS*/ `db` ...                 ClickHouse takes /*!...*/ as a comment
  anything else                     kept (the /*!...*/ SET headers)

The columns get the ClickHouse type that stores the values mydumper dumps
(see clickhouse_type), Nullable unless they are NOT NULL. The generated
columns, whose values are not dumped, the indexes, constraints, defaults,
comments and table options are left out. The CREATE TABLE is read as SHOW
CREATE TABLE writes it: one column or index per line.
"""
import re
import sys

INTEGERS = {'tinyint': 'Int8', 'smallint': 'Int16', 'mediumint': 'Int32',
            'int': 'Int32', 'integer': 'Int32', 'bigint': 'Int64'}


def clickhouse_type(mysql_type, is_unsigned):
    """The ClickHouse type of a MySQL type, as "decimal(10,2)". Any type that
    is not a number nor a date is a String: ClickHouse strings are bytes, so
    text, binary, ENUM, SET, JSON, BIT, TIME and spatial values are kept as
    mydumper writes them."""
    m = re.match(r'(\w+)(\(.*\))?', mysql_type)
    base, args = m.group(1).lower(), m.group(2)
    if base in INTEGERS:
        return ('U' if is_unsigned else '') + INTEGERS[base]
    if base == 'float':
        return 'Float32'
    if base in ('double', 'real'):
        return 'Float64'
    if base in ('decimal', 'numeric'):
        # DECIMAL alone is DECIMAL(10,0) in MySQL
        return 'Decimal' + (args or '(10,0)')
    if base == 'year':
        return 'UInt16'
    if base == 'date':
        # Date only goes from 1970: Date32 from 1900
        return 'Date32'
    if base in ('datetime', 'timestamp'):
        # DateTime only goes from 1970 and has no fraction of second
        return 'DateTime64' + (args or '(0)')
    return 'String'


def skip_identifier(s, i, quote):
    """Index after the identifier quoted with quote at s[i], or -1"""
    j = i + 1
    while j < len(s):
        if s[j] == quote:
            if j + 1 < len(s) and s[j + 1] == quote:
                j += 2
                continue
            return j + 1
        j += 1
    return -1


def skip_string(s, i):
    """Index after the string literal quoted with ' or " at s[i]"""
    q, j = s[i], i + 1
    while j < len(s):
        if s[j] == '\\':
            j += 2
            continue
        if s[j] == q:
            if j + 1 < len(s) and s[j + 1] == q:
                j += 2
                continue
            return j + 1
        j += 1
    return j


def attribute_words(s):
    """The words of a column definition after its type, in upper case, without
    string literals and parenthesized expressions (DEFAULT, COMMENT, the
    expression of a generated column), which may hold any word"""
    out, depth, i = [], 0, 0
    while i < len(s):
        c = s[i]
        if c in '\'"':
            i = skip_string(s, i)
            continue
        if c == '(':
            depth += 1
        elif c == ')':
            depth = max(depth - 1, 0)
        elif depth == 0:
            out.append(c.upper() if (c.isalnum() or c == '_') else ' ')
        i += 1
    return ''.join(out).split()


def column(line, quote):
    """The ClickHouse column of a MySQL column line, or None for a generated
    column, whose values mydumper does not dump"""
    end = skip_identifier(line, 0, quote)
    if end < 0:
        return None
    name, rest = line[:end], line[end:].lstrip(' ')
    i = 0
    while i < len(rest) and rest[i] not in ' (,':
        i += 1
    if i < len(rest) and rest[i] == '(':
        depth = 0
        while i < len(rest):
            if rest[i] in '\'"':
                i = skip_string(rest, i)
                continue
            if rest[i] == '(':
                depth += 1
            elif rest[i] == ')':
                depth -= 1
                if depth == 0:
                    i += 1
                    break
            i += 1
    words = attribute_words(rest[i:])
    if set(words) & {'GENERATED', 'VIRTUAL', 'STORED', 'PERSISTENT'}:
        return None
    sql_type = clickhouse_type(rest[:i], 'UNSIGNED' in words)
    not_null = any(words[k] == 'NOT' and words[k + 1] == 'NULL' for k in range(len(words) - 1))
    return '%s %s' % (name, sql_type if not_null else 'Nullable(%s)' % sql_type)


def primary_key(line, quote):
    """The columns of "PRIMARY KEY (`a`,`b`(10))", without the prefix lengths"""
    columns, i = [], line.find('(') + 1
    while 0 < i < len(line) and line[i] != ')':
        if line[i] == quote:
            end = skip_identifier(line, i, quote)
            if end < 0:
                break
            columns.append(line[i:end])
            i = end
        elif line[i] == '(':
            i = line.find(')', i) + 1  # a prefix length, as `b`(10)
        else:
            i += 1
    return columns


def translate_table(statement, quote='`'):
    m = re.match(r'CREATE TABLE (IF NOT EXISTS )?', statement, re.I)
    i = m.end()
    if i >= len(statement) or statement[i] != quote:
        return statement
    i = skip_identifier(statement, i, quote)
    if i > 0 and statement[i:i + 2] == '.' + quote:  # db.table
        i = skip_identifier(statement, i + 1, quote)
    if i < 0:
        return statement
    while i < len(statement) and statement[i] == ' ':
        i += 1
    if i >= len(statement) or statement[i] != '(':
        return statement
    head, columns, order_by, closed = statement[:i], [], None, False
    for line in statement[i + 1:].split('\n'):
        line = line.strip()
        if not line:
            continue
        if line.startswith(')'):
            closed = True
            break
        line = line.rstrip(',')
        if line.startswith(quote):
            c = column(line, quote)
            if c:
                columns.append(c)
        elif line.upper().startswith('PRIMARY KEY'):
            order_by = primary_key(line, quote)
        # KEY, UNIQUE KEY, FULLTEXT, SPATIAL, CONSTRAINT and CHECK are left out
    if not closed or not columns:
        return statement
    return '%s(\n  %s\n) ENGINE = MergeTree ORDER BY %s' % (
        head, ',\n  '.join(columns), '(%s)' % ','.join(order_by) if order_by else 'tuple()')


def translate(statement):
    body = statement.lstrip('\n')
    if re.match(r'CREATE TABLE ', body, re.I):
        return translate_table(body)
    if re.match(r'CREATE DATABASE ', body, re.I):
        return body.replace('/*!32312 IF NOT EXISTS*/', 'IF NOT EXISTS', 1)
    return statement


def main():
    content = sys.stdin.read()
    out = []
    for statement in content.split(';\n'):
        if statement.strip():
            out.append(translate(statement) + ';\n')
    sys.stdout.write(''.join(out))


if __name__ == '__main__':
    main()
