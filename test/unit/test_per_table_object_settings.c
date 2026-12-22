/* The per table settings of myloader (skip-create-table, skip-create-view, skip-triggers,
   skip-indexes, skip-constraints and no-data) resolved by append_new_db_table().
   skip-indexes and skip-constraints are struct skip_filter (#2469). */
#include <glib.h>
#include "common.h"
#include "checksum.h"
#include "myloader/myloader_table.h"
#include "myloader/myloader_database.h"
#include "myloader/myloader_common.h"

GHashTable *conf_per_table;
guint       max_threads_per_table = 1, num_threads = 1, retry_count = 0;
gboolean    schema_checksums = TRUE, routine_checksums, data_checksums = FALSE;
gboolean    skip_view_checksums = FALSE, skip_table_checksums = FALSE;
gboolean    skip_index_checksums, skip_trigger_checksums, skip_data_checksums = FALSE;
gboolean    skip_create_table = FALSE, skip_create_view = FALSE, skip_triggers = FALSE, no_data = FALSE;
struct skip_filter skip_indexes, skip_constraints;
/* What no value, 0 or a list give */
static struct skip_filter all_indexes = {ELEMENT_INDEX_TYPES, NULL, TRUE, (gchar *)"1"};
static struct skip_filter all_constraints = {ELEMENT_CONSTRAINT_TYPES, NULL, TRUE, (gchar *)"1"};
static struct skip_filter nothing = {0, NULL, FALSE, (gchar *)"0"};
static struct skip_filter fulltext = {ELEMENT_FULLTEXT, NULL, FALSE, (gchar *)"FULLTEXT"};

void trace(const char *fmt, ...) { (void)fmt; }
void refresh_table_list_without_table_hash_lock(struct configuration *conf, gboolean force)
{
  (void)conf;
  (void)force;
}
/* Only NONE matters here: it is the only object_to_import value that sets every field */
void parse_object_scope(struct object_scope *scope, gchar *value)
{
  gboolean none = !g_strcmp0(value, "NONE");
  *scope = (struct object_scope){none, none, none, none, none, none};
}
gchar *build_dbt_key(gchar *a, gchar *b) { return g_strdup_printf("%s.%s", a, b); }
gchar *build_config_file_dbt_key(const gchar *a, const gchar *b) { return g_strdup_printf("%s.%s", a, b); }
void  *m_coalesce_hash(GHashTable *hash, gchar *table_key, gchar *any_db_key, gchar *any_table_key)
{
  if (!hash)
    return NULL;
  gpointer value = g_hash_table_lookup(hash, table_key);
  if (!value)
    value = g_hash_table_lookup(hash, any_db_key);
  return value ? value : g_hash_table_lookup(hash, any_table_key);
}

/* Sets key in the section: "db.t" for [`db`.`t`], ".t" for [``.`t`] and "db." for [`db`.``] */
static void set(const gchar *key, const gchar *section, gpointer value)
{
  GHashTable *ht = g_hash_table_lookup(conf_per_table, key);
  if (!ht)
  {
    ht = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
    g_hash_table_insert(conf_per_table, g_strdup(key), ht);
  }
  g_hash_table_insert(ht, g_strdup(section), value);
}

static struct db_table *new_table(gboolean is_view)
{
  static GMutex        mutex;
  struct configuration conf = {0};
  conf.table_hash = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
  conf.table_hash_mutex = &mutex;
  initialize_table(&conf);
  static gchar           database_name[] = "db", table_name[] = "t";
  static struct database database = {0};
  database.source_database = database.database_name_in_filename = database.target_database = database_name;
  struct db_table *table = NULL;
  g_assert_true(append_new_db_table(&table, &database, g_strdup(table_name), table_name, is_view));
  return table;
}

static void reset(void)
{
  if (conf_per_table)
    g_hash_table_destroy(conf_per_table);
  conf_per_table = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, (GDestroyNotify)g_hash_table_destroy);
  skip_create_table = skip_create_view = skip_triggers = no_data = FALSE;
  skip_indexes = skip_constraints = nothing;
}

static void expect(struct db_table *t, gboolean create_table, gboolean view, gboolean trigger, gboolean index, gboolean constraint, gboolean data)
{
  struct object_scope *o = &t->object_to_import;
  g_assert_cmpint(o->no_schema, ==, create_table);
  g_assert_cmpint(o->no_view, ==, view);
  g_assert_cmpint(o->no_trigger, ==, trigger);
  g_assert_cmpint(o->no_index, ==, index);
  g_assert_cmpint(o->no_constraint, ==, constraint);
  g_assert_cmpint(o->no_data, ==, data);
}

int main(void)
{
  /* Nothing set: everything is restored */
  reset();
  expect(new_table(FALSE), FALSE, FALSE, FALSE, FALSE, FALSE, FALSE);

  /* The global options are the default of every table */
  reset();
  skip_create_table = skip_create_view = skip_triggers = no_data = TRUE;
  skip_indexes = all_indexes;
  skip_constraints = all_constraints;
  expect(new_table(FALSE), TRUE, TRUE, TRUE, TRUE, TRUE, TRUE);

  /* A table setting overrides the global option, also to restore what it skips */
  reset();
  skip_indexes = all_indexes;
  no_data = TRUE;
  set(SKIP_INDEXES, "db.t", &nothing);
  set(SKIP_CONSTRAINTS, "db.t", &all_constraints);
  struct db_table *t = new_table(FALSE);
  expect(t, FALSE, FALSE, FALSE, FALSE, TRUE, TRUE);
  /* The index checksum follows the indexes that are restored */
  g_assert_false(t->checksum.skip_index);
  g_assert_true(t->skip_indexes == &nothing);
  g_assert_true(t->skip_indexes_on_table && t->skip_constraints_on_table);

  /* Some indexes: not every index is restored, nor verified (#2469) */
  reset();
  set(SKIP_INDEXES, "db.", &fulltext);
  t = new_table(FALSE);
  expect(t, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE);
  g_assert_true(t->skip_indexes == &fulltext);
  g_assert_true(t->checksum.skip_index);
  /* Set by a wildcard section: its names are not checked on the table */
  g_assert_false(t->skip_indexes_on_table);
  /* The global option, the same */
  reset();
  skip_indexes = fulltext;
  t = new_table(FALSE);
  expect(t, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE);
  g_assert_true(t->skip_indexes == &skip_indexes);
  g_assert_true(t->checksum.skip_index);
  g_assert_false(t->skip_indexes_on_table);

  /* [`db`.`t`] before [``.`t`] before [`db`.``] */
  reset();
  set(SKIP_CREATE_TABLE, "db.", PER_TABLE_TRUE);
  set(SKIP_CREATE_TABLE, ".t", PER_TABLE_FALSE);
  set(NO_DATA, "db.", PER_TABLE_TRUE);
  set(SKIP_CREATE_VIEW, ".t", PER_TABLE_TRUE);
  set(SKIP_TRIGGERS, "db.", PER_TABLE_TRUE);
  set(SKIP_TRIGGERS, "db.t", PER_TABLE_FALSE);
  expect(new_table(FALSE), FALSE, TRUE, FALSE, FALSE, FALSE, TRUE);

  /* Only the secondary indexes of every table of db */
  reset();
  set(SKIP_CREATE_TABLE, "db.", PER_TABLE_TRUE);
  set(SKIP_CREATE_VIEW, "db.", PER_TABLE_TRUE);
  set(SKIP_TRIGGERS, "db.", PER_TABLE_TRUE);
  set(SKIP_CONSTRAINTS, "db.", &all_constraints);
  set(NO_DATA, "db.", PER_TABLE_TRUE);
  expect(new_table(FALSE), TRUE, TRUE, TRUE, FALSE, TRUE, TRUE);

  /* The deprecated object_to_import still works, and the new settings override it */
  reset();
  set(OBJECT_TO_IMPORT, "db.t", (gpointer) "NONE");
  expect(new_table(FALSE), TRUE, TRUE, TRUE, TRUE, TRUE, TRUE);
  set(SKIP_INDEXES, "db.t", &nothing);
  expect(new_table(FALSE), TRUE, TRUE, TRUE, FALSE, TRUE, TRUE);

  /* is_view of the metadata is kept on a new table, to skip the placeholder table of a skipped view */
  reset();
  g_assert_true(new_table(TRUE)->is_view);
  g_assert_false(new_table(FALSE)->is_view);
  /* A view that is not created is not verified */
  g_assert_false(new_table(TRUE)->checksum.skip_schema);
  set(SKIP_CREATE_VIEW, "db.t", PER_TABLE_TRUE);
  g_assert_true(new_table(TRUE)->checksum.skip_schema);

  g_hash_table_destroy(conf_per_table);
  g_print("Per table object settings passed.\n");
  return 0;
}
