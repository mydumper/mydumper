/*
 * test_restore_job_order.c
 *
 * myloader takes the data files of a table in the order of their keys, which
 * depends on how mydumper has numbered them: data_files_order in the metadata
 * (#2490).
 * BITWISE: the half with the higher keys of a split at depth d has part + 2^d,
 * so the lowest bit that differs decides.
 * SEQUENTIAL: the number comes from the values, and can be negative.
 */

#include <glib.h>

#include "myloader/myloader_restore_job.h"

gint cmp_restore_job_bitwise(gconstpointer rj1, gconstpointer rj2);
gint cmp_restore_job_sequential(gconstpointer rj1, gconstpointer rj2);

static void add_jobs(GPtrArray *in_key_order, guint64 part)
{
  for (guint sub_part = 0; sub_part < 3; sub_part++)
  {
    struct restore_job *rj = g_new0(struct restore_job, 1);
    rj->data.drj = g_new0(struct data_restore_job, 1);
    rj->data.drj->part = part;
    rj->data.drj->sub_part = sub_part;
    g_ptr_array_add(in_key_order, rj);
  }
}

// Splits as mydumper: the lower keys keep the number, and are added first
static void split(GPtrArray *in_key_order, guint64 part, guint depth, guint levels)
{
  if (levels == 0)
  {
    add_jobs(in_key_order, part);
    return;
  }
  split(in_key_order, part, depth + 1, levels - 1);
  // Not all the halves are split the same number of times
  split(in_key_order, part + (G_GUINT64_CONSTANT(1) << depth), depth + 1, (part + depth) % 3 == 0 ? 0 : levels - 1);
}

static void check_order(GPtrArray *expected, GCompareFunc cmp)
{
  GList *list = NULL;
  GRand *rand = g_rand_new_with_seed(2490);
  g_assert_cmpuint(expected->len, >, 20);
  // Shuffled, always in the same way
  for (guint i = 0; i < expected->len; i++)
    list = g_list_insert(list, g_ptr_array_index(expected, i), g_rand_int_range(rand, 0, i + 1));
  g_rand_free(rand);
  list = g_list_sort(list, cmp);

  guint i = 0;
  for (GList *l = list; l; l = l->next, i++)
    g_assert_true(l->data == g_ptr_array_index(expected, i));
  g_assert_cmpuint(i, ==, expected->len);
  g_list_free(list);
  g_ptr_array_free(expected, TRUE);
}

int main(void)
{
  // From depth 0, across the bit 32, and up to the highest bit
  const guint first_depth[] = {0, 29, 58};
  for (guint n = 0; n < G_N_ELEMENTS(first_depth); n++)
  {
    GPtrArray *expected = g_ptr_array_new();
    split(expected, 0, first_depth[n], 6);
    check_order(expected, cmp_restore_job_bitwise);
  }

  GPtrArray *expected = g_ptr_array_new();
  for (gint64 part = -5; part <= 5; part++)
    add_jobs(expected, (guint64)part);
  // Numbers that are the same on their lower 32 bits
  add_jobs(expected, G_GUINT64_CONSTANT(4294967297));
  add_jobs(expected, G_GUINT64_CONSTANT(8589934593));
  check_order(expected, cmp_restore_job_sequential);
  g_print("restore job order test passed\n");
  return 0;
}
