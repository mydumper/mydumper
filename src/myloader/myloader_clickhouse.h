/* Restore into ClickHouse through its MySQL protocol port (issue #886). */
#ifndef MYLOADER_CLICKHOUSE_H
#define MYLOADER_CLICKHOUSE_H

#include <glib.h>

gchar *clickhouse_column_type(const gchar *mysql_type, gboolean is_unsigned);
gchar *clickhouse_create_table(const gchar *create_table, gchar quote);

#endif
