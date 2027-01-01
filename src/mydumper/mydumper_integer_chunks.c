/*
    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU General Public License as published by
    the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU General Public License for more details.

    You should have received a copy of the GNU General Public License
    along with this program.  If not, see <http://www.gnu.org/licenses/>.

        Authors:    Domas Mituzas, Facebook ( domas at fb dot com )
                    Mark Leith, Oracle Corporation (mark dot leith at oracle dot com)
                    Andrew Hutchings, MariaDB Foundation (andrew at mariadb dot org)
                    Max Bubenick, Percona RDBA (max dot bubenick at percona dot com)
                    David Ducos, Percona (david dot ducos at percona dot com)
*/

#include <errno.h>
#include <gio/gio.h>
#include <glib.h>
#include <glib/gstdio.h>
#include <math.h>
#include <mysql.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "mydumper/mydumper_integer_chunks.h"

#include "mydumper/mydumper.h"
#include "mydumper/mydumper_chunks.h"
#include "mydumper/mydumper_common.h"
#include "mydumper/mydumper_database.h"
#include "mydumper/mydumper_global.h"
#include "mydumper/mydumper_jobs.h"
#include "mydumper/mydumper_start_dump.h"
#include "mydumper/mydumper_working_thread.h"
#include "mydumper/mydumper_write.h"

extern guint max_split_of_step_in_integer_chunk;
guint64      min_integer_chunk_step_size = 0;
guint64      max_integer_chunk_step_size = 0;

extern guint max_time_per_select;

// With --use-defer, a table can always be split in this many chunks, even if
// it has fewer rows
#define MIN_DEFERRED_CHUNKS 1000

guint64 gint64_abs(gint64 a)
{
  if (a >= 0)
    return a;
  return -a;
}

/* The minimum, cursor and maximum of a step can be the ends of their type, so
 * the arithmetic on them must not overflow (#2466) */

// hi - lo, for lo <= hi, which can be above G_MAXINT64
guint64 signed_distance(gint64 lo, gint64 hi)
{
  return (guint64)hi - (guint64)lo;
}

static guint64 distance_to_max(struct integer_step *ics, gboolean from_cursor)
{
  if (ics->is_unsigned)
    return ics->type.unsign.max - (from_cursor ? ics->type.unsign.cursor : ics->type.unsign.min);
  return signed_distance(from_cursor ? ics->type.sign.cursor : ics->type.sign.min, ics->type.sign.max);
}

static gboolean is_empty_range(struct integer_step *ics)
{
  return ics->is_unsigned ? ics->type.unsign.min > ics->type.unsign.max : ics->type.sign.min > ics->type.sign.max;
}

// Leaves min above max without computing max + 1, which can overflow
static void set_integer_step_finished(struct integer_step *ics)
{
  if (ics->is_unsigned)
  {
    if (ics->type.unsign.max == G_MAXUINT64)
    {
      ics->type.unsign.min = ics->type.unsign.max;
      ics->type.unsign.max--;
    }
    else
      ics->type.unsign.min = ics->type.unsign.max + 1;
    ics->type.unsign.cursor = ics->type.unsign.max;
  }
  else
  {
    if (ics->type.sign.max == G_MAXINT64)
    {
      ics->type.sign.min = ics->type.sign.max;
      ics->type.sign.max--;
    }
    else
      ics->type.sign.min = ics->type.sign.max + 1;
    ics->type.sign.cursor = ics->type.sign.max;
  }
}

/* A fixed step splits the values in chunks of step values, from a multiple of
 * step to the value before the next one, also for negative values: the
 * division rounds down, not toward zero */

static gint64 floor_div_signed(gint64 value, guint64 step)
{
  gint64 q = value / (gint64)step;
  return value % (gint64)step < 0 ? q - 1 : q;
}

// From the first value of the chunk of value to value
static guint64 fixed_step_offset(struct integer_step *ics, guint64 unsigned_value, gint64 signed_value)
{
  if (ics->is_unsigned)
    return unsigned_value % ics->step;
  gint64 r = signed_value % (gint64)ics->step;
  return r < 0 ? (guint64)(r + (gint64)ics->step) : (guint64)r;
}

// How many chunks there are from the chunk of the minimum or the cursor to
// the chunk of the maximum
static guint64 fixed_step_chunks_to_max(struct integer_step *ics, gboolean from_cursor)
{
  if (ics->is_unsigned)
    return ics->type.unsign.max / ics->step - (from_cursor ? ics->type.unsign.cursor : ics->type.unsign.min) / ics->step;
  return (guint64)floor_div_signed(ics->type.sign.max, ics->step) - (guint64)floor_div_signed(from_cursor ? ics->type.sign.cursor : ics->type.sign.min, ics->step);
}

// The file number of the chunk of the minimum: as the chunks are
// consecutive, so are their numbers, wrapping around
static guint64 fixed_step_part(struct integer_step *ics)
{
  if (ics->is_unsigned)
    return ics->type.unsign.min / ics->step + 1;
  return (guint64)floor_div_signed(ics->type.sign.min, ics->step) + 1;
}

// Sets the cursor step - 1 values after the minimum, or for a fixed step at
// the end of the chunk of the minimum, and not after the maximum
static void set_cursor_by_step(struct integer_step *ics, guint64 step)
{
  guint64 room = step > 0 ? step - 1 : 0;
  if (ics->is_step_fixed_length)
    room -= fixed_step_offset(ics, ics->type.unsign.min, ics->type.sign.min);
  if (distance_to_max(ics, FALSE) <= room)
  {
    if (ics->is_unsigned)
      ics->type.unsign.cursor = ics->type.unsign.max;
    else
      ics->type.sign.cursor = ics->type.sign.max;
  }
  else if (ics->is_unsigned)
    ics->type.unsign.cursor = ics->type.unsign.min + room;
  else
    ics->type.sign.cursor = (gint64)((guint64)ics->type.sign.min + room);
}

static void initialize_integer_step(union chunk_step *cs, gboolean is_unsigned, union type type, gboolean is_step_fixed_length, guint64 step, guint64 min_css, guint64 max_css, gboolean check_min, gboolean check_max, guint64 rows_in_explain)
{
  cs->integer_step.is_unsigned = is_unsigned;
  cs->integer_step.min_chunk_step_size = min_css;
  cs->integer_step.max_chunk_step_size = max_css;
  if (cs->integer_step.is_unsigned)
  {
    cs->integer_step.type.unsign.min = type.unsign.min;
    cs->integer_step.type.unsign.cursor = cs->integer_step.type.unsign.min;
    cs->integer_step.type.unsign.max = type.unsign.max;
    cs->integer_step.step = step;
  }
  else
  {
    cs->integer_step.type.sign.min = type.sign.min;
    cs->integer_step.type.sign.cursor = cs->integer_step.type.sign.min;
    cs->integer_step.type.sign.max = type.sign.max;
    cs->integer_step.step = step;
  }
  cs->integer_step.estimated_remaining_steps = step > 0 ? distance_to_max(&cs->integer_step, FALSE) / step : 1;
  cs->integer_step.is_step_fixed_length = is_step_fixed_length;
  cs->integer_step.check_max = check_max;
  cs->integer_step.check_min = check_min;
  cs->integer_step.rows_in_explain = rows_in_explain;
  cs->integer_step.max_deferred_chunks = MAX(step > 0 ? rows_in_explain / step : 0, MIN_DEFERRED_CHUNKS);
}

static union chunk_step *new_integer_step(gboolean is_unsigned, union type type, gboolean is_step_fixed_length, guint64 step, guint64 min_css, guint64 max_css, gboolean check_min, gboolean check_max, guint64 rows_in_explain)
{
  union chunk_step *cs = g_new0(union chunk_step, 1);
  initialize_integer_step(cs, is_unsigned, type, is_step_fixed_length, step, min_css, max_css, check_min, check_max, rows_in_explain);
  return cs;
}

void free_integer_step_item(struct chunk_step_item *csi);

static void initialize_integer_step_item(struct chunk_step_item *csi, gboolean include_null, GString *prefix, gchar *field, gboolean is_unsigned, union type type, guint deep, gboolean is_step_fixed_length, guint64 step, guint64 min_css, guint64 max_css, guint64 part, gboolean check_min, gboolean check_max, struct chunk_step_item *next, guint position, gboolean multicolumn, guint64 rows_in_explain)
{
  csi->chunk_step = new_integer_step(is_unsigned, type, is_step_fixed_length, step, min_css, max_css, check_min, check_max, rows_in_explain);
  csi->chunk_type = INTEGER;
  csi->position = position;
  csi->next = next;
  csi->status = UNASSIGNED;
  csi->chunk_functions.process = &process_integer_chunk;
  csi->chunk_functions.free = &free_integer_step_item;
  //  csi->chunk_functions.update_where = &get_integer_chunk_where;
  csi->chunk_functions.get_next = &get_next_integer_chunk;
  csi->where = g_string_new("");
  csi->include_null = include_null;
  csi->prefix = prefix;
  csi->field = g_strdup(field);
  csi->mutex = g_mutex_new();
  csi->part = part;
  csi->deep = deep;
  csi->needs_refresh = FALSE;
  csi->multicolumn = multicolumn;
}

struct chunk_step_item *new_integer_step_item(gboolean include_null, GString *prefix, gchar *field, gboolean is_unsigned, union type type, guint deep, gboolean is_step_fixed_length, guint64 step, guint64 min_css, guint64 max_css, guint64 part, gboolean check_min, gboolean check_max, struct chunk_step_item *next, guint position, gboolean multicolumn, guint64 rows_in_explain)
{
  struct chunk_step_item *csi = g_new0(struct chunk_step_item, 1);
  initialize_integer_step_item(csi, include_null, prefix, field, is_unsigned, type, deep, is_step_fixed_length, step, min_css, max_css, part, check_min, check_max, next, position, multicolumn, rows_in_explain);
  return csi;
}

// The values that have rows_per_chunk rows, if the rows are evenly distributed
// on distance + 1 values
static guint64 get_step_for_rows(guint64 distance, guint64 rows, guint64 rows_per_chunk)
{
  guint64 chunks = MAX(rows / rows_per_chunk + (rows % rows_per_chunk > 0 ? 1 : 0), 1);
  guint64 step = distance / chunks;
  return step < G_MAXUINT64 ? step + 1 : step;
}

/* An integer column with less values than the rows of a chunk is split by rows
 * instead of by values (#2490): the step, in values, is the one that should
 * have rows_per_chunk rows, if they are evenly distributed, and
 * fit_step_to_rows_per_chunk() corrects it before each chunk is dumped. With
 * multicolumn, the values with more rows than a chunk are split by the next
 * column of the key, which is split by rows too. */
struct chunk_step_item *new_row_based_integer_step_item(GString *prefix, gchar *field, gboolean is_unsigned, union type type, guint64 rows, guint64 rows_per_chunk, guint64 min_css, guint64 max_css, guint position, gboolean multicolumn)
{
  guint64                 distance = is_unsigned ? type.unsign.max - type.unsign.min : signed_distance(type.sign.min, type.sign.max);
  guint64                 step = get_step_for_rows(distance, rows, rows_per_chunk);
  struct chunk_step_item *csi = new_integer_step_item(TRUE, prefix, field, is_unsigned, type, 0, FALSE, step, min_css, max_css, 0, FALSE, FALSE, NULL, position, multicolumn, rows);
  csi->chunk_step->integer_step.rows_per_chunk = rows_per_chunk;
  return csi;
}

void free_integer_step(union chunk_step *cs)
{
  if (cs)
    g_free(cs);
}

void free_integer_step_item(struct chunk_step_item *csi)
{
  if (csi && csi->chunk_step)
  {
    free_integer_step(csi->chunk_step);
    csi->chunk_step = NULL;
  }
  if (csi->where)
  {
    g_string_free(csi->where, TRUE);
    csi->where = NULL;
  }
  if (csi->field)
  {
    g_free(csi->field);
    csi->field = NULL;
  }
  if (csi->mutex)
  {
    g_mutex_free(csi->mutex);
    csi->mutex = NULL;
  }

  // We cannot free it here, otherwise get_next_integer_chunk() fails
  // g_free(csi);
}

void print_type(union type *type, gboolean is_unsigned)
{
  if (is_unsigned)
    g_message("new_integer_step_item: min: %" G_GUINT64_FORMAT "| max: %" G_GINT64_FORMAT, type->sign.min, type->sign.max);
  else
    g_message("new_integer_step_item: min: %" G_GINT64_FORMAT "| max: %" G_GINT64_FORMAT, type->sign.min, type->sign.max);
}

struct chunk_step_item *split_chunk_step(struct chunk_step_item *csi)
{
  struct chunk_step_item *new_csi = NULL;
  guint64                 part = csi->part;
  gint64                  new_minmax_signed = 0;
  guint64                 new_minmax_unsigned = 0;
  union type              type;
  struct integer_step    *ics = &(csi->chunk_step->integer_step);
  if (ics->is_unsigned)
  {
    type.unsign.max = ics->type.unsign.max;
    if (csi->status == DUMPING_CHUNK)
      type.unsign.min = ics->type.unsign.cursor;
    else
      type.unsign.min = ics->type.unsign.min;
  }
  else
  {
    type.sign.max = ics->type.sign.max;
    if (csi->status == DUMPING_CHUNK)
      type.sign.min = ics->type.sign.cursor;
    else
      type.sign.min = ics->type.sign.min;
  }

  if (ics->rows_per_chunk > 0)
  {
    // The new chunk starts a whole number of steps after the minimum, or
    // after the cursor, and takes half of the remaining steps
    gboolean from_cursor = csi->status == DUMPING_CHUNK;
    guint64  first = from_cursor ? 1 : 0;
    guint64  last_step = (distance_to_max(ics, from_cursor) - first) / ics->step;
    guint64  keep = from_cursor ? last_step / 2 + last_step % 2 : last_step / 2 + 1;
    part = get_part_of_new_half(csi);
    if (ics->is_unsigned)
    {
      new_minmax_unsigned = type.unsign.min + first + keep * ics->step;
      type.unsign.min = new_minmax_unsigned;
    }
    else
    {
      new_minmax_signed = (gint64)((guint64)type.sign.min + first + keep * ics->step);
      type.sign.min = new_minmax_signed;
    }
  }
  else if (ics->is_step_fixed_length)
  {
    // The new chunk starts at the chunk halfway from the one of the minimum,
    // or of the cursor, to the one of the maximum
    guint64 chunks = fixed_step_chunks_to_max(ics, csi->status == DUMPING_CHUNK);
    if (chunks == 0)
      return NULL;
    guint64 jump = ics->step * (chunks / 2 + 1) - fixed_step_offset(ics, type.unsign.min, type.sign.min);
    if (ics->is_unsigned)
    {
      new_minmax_unsigned = type.unsign.min + jump;
      type.unsign.min = new_minmax_unsigned;
    }
    else
    {
      new_minmax_signed = (gint64)((guint64)type.sign.min + jump);
      type.sign.min = new_minmax_signed;
    }
  }
  else
  {
    part = get_part_of_new_half(csi);
    if (ics->is_unsigned)
    {
      new_minmax_unsigned = type.unsign.min + (ics->type.unsign.max / 2 - type.unsign.min / 2);
      if (new_minmax_unsigned == type.unsign.min)
        new_minmax_unsigned++;
      type.unsign.min = new_minmax_unsigned;
    }
    else
    {
      new_minmax_signed = type.sign.min + (ics->type.sign.max / 2 - type.sign.min / 2);
      if (new_minmax_signed == type.sign.min)
        new_minmax_signed++;
      type.sign.min = new_minmax_signed;
      trace("Signed Chunk split like this: min: %" G_GINT64_FORMAT " | Mid: %" G_GINT64_FORMAT " | max: %" G_GINT64_FORMAT, type.sign.min, new_minmax_signed, type.sign.max);
    }
  }
  // print_type(&type, ics->is_unsigned);
  new_csi = new_integer_step_item(FALSE, NULL, csi->field, csi->chunk_step->integer_step.is_unsigned, type, csi->deep + 1, csi->chunk_step->integer_step.is_step_fixed_length, csi->chunk_step->integer_step.step, csi->chunk_step->integer_step.min_chunk_step_size, csi->chunk_step->integer_step.max_chunk_step_size, part, TRUE, TRUE /*csi->chunk_step->integer_step.check_max*/, NULL, csi->position, csi->multicolumn, 0);
  new_csi->status = ASSIGNED;
  new_csi->chunk_step->integer_step.rows_per_chunk = ics->rows_per_chunk;
  new_csi->chunk_step->integer_step.max_deferred_chunks = ics->max_deferred_chunks / 2;
  ics->max_deferred_chunks -= ics->max_deferred_chunks / 2;
  if (ics->is_step_fixed_length)
    new_csi->part = fixed_step_part(&new_csi->chunk_step->integer_step);

  csi->chunk_step->integer_step.check_max = TRUE;
  if (ics->is_unsigned)
  {
    //    csi->chunk_step->integer_step.rows_in_explain = csi->chunk_step->integer_step.rows_in_explain * gint64_abs( new_minmax_unsigned - 1 - csi->chunk_step->integer_step.type.unsign.min ) / gint64_abs(csi->chunk_step->integer_step.type.unsign.max - csi->chunk_step->integer_step.type.unsign.min);
    //    new_csi->chunk_step->integer_step.rows_in_explain = csi->chunk_step->integer_step.rows_in_explain * gint64_abs( new_csi->chunk_step->integer_step.type.unsign.max - new_minmax_unsigned - 1 ) / gint64_abs(new_csi->chunk_step->integer_step.type.unsign.max - new_csi->chunk_step->integer_step.type.unsign.min);

    csi->chunk_step->integer_step.type.unsign.max = new_minmax_unsigned - 1;
  }
  else
  {
    //    csi->chunk_step->integer_step.rows_in_explain = csi->chunk_step->integer_step.rows_in_explain * ( new_minmax_signed - 1 - csi->chunk_step->integer_step.type.sign.min ) / (csi->chunk_step->integer_step.type.sign.max - csi->chunk_step->integer_step.type.sign.min);
    //    new_csi->chunk_step->integer_step.rows_in_explain = csi->chunk_step->integer_step.rows_in_explain * gint64_abs( new_csi->chunk_step->integer_step.type.sign.max - new_minmax_signed - 1 ) / gint64_abs(new_csi->chunk_step->integer_step.type.sign.max - new_csi->chunk_step->integer_step.type.sign.min);

    csi->chunk_step->integer_step.type.sign.max = new_minmax_signed - 1;
  }
  csi->deep = csi->deep + 1;

  return new_csi;
}

gboolean has_only_one_level(struct chunk_step_item *csi)
{
  return (csi->chunk_step->integer_step.is_step_fixed_length && ((
                                                                     csi->chunk_step->integer_step.is_unsigned && csi->chunk_step->integer_step.type.unsign.max == csi->chunk_step->integer_step.type.unsign.min) ||
                                                                    (!csi->chunk_step->integer_step.is_unsigned && csi->chunk_step->integer_step.type.sign.max == csi->chunk_step->integer_step.type.sign.min)));
}

static gboolean is_splitable(struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  if (is_empty_range(ics))
    return FALSE;
  // With --use-defer the chunks are dumped once all of them are assigned, so
  // no worker has skipped the gaps between the keys yet. Without a limit, a
  // few keys far from each other are split in a chunk for each step between
  // them, which can be more than 10^15. The worker of a chunk dumps all its steps
  if (use_defer && ics->rows_per_chunk == 0 && ics->max_deferred_chunks <= 1)
    return FALSE;
  if (ics->is_step_fixed_length)
    // There is a chunk between the one of the minimum and the one of the maximum
    return ics->step > 0 && fixed_step_chunks_to_max(ics, FALSE) > 1;
  // It is not the last chunk
  if (ics->is_unsigned ? ics->type.unsign.cursor >= ics->type.unsign.max : ics->type.sign.cursor >= ics->type.sign.max)
    return FALSE;
  // As this chunk is dumping data, another thread can continue with the remaining rows
  if (csi->status == DUMPING_CHUNK)
    // By rows, what is after the cursor is another chunk even if it has less
    // values than the step
    return ics->rows_per_chunk > 0 || distance_to_max(ics, TRUE) >= ics->step;
  // As this chunk is going to process another step, another thread can continue with the remaining rows
  if (csi->status == ASSIGNED)
    return distance_to_max(ics, FALSE) >= ics->step;
  return FALSE;
}

static gboolean is_last_step(struct chunk_step_item *csi)
{
  return (
      (csi->chunk_step->integer_step.is_unsigned && ((csi->status == DUMPING_CHUNK && csi->chunk_step->integer_step.type.unsign.max == csi->chunk_step->integer_step.type.unsign.cursor))) ||
      (!csi->chunk_step->integer_step.is_unsigned && ((csi->status == DUMPING_CHUNK && csi->chunk_step->integer_step.type.sign.max == csi->chunk_step->integer_step.type.sign.cursor))));
  /*
  static
  gboolean is_last_step(struct chunk_step_item *csi){
  return ( !csi->chunk_step->integer_step.is_step_fixed_length  && (
        ( csi->chunk_step->integer_step.is_unsigned && (csi->chunk_step->integer_step.type.unsign.cursor < csi->chunk_step->integer_step.type.unsign.max
          && (
               ( csi->status == DUMPING_CHUNK && (csi->chunk_step->integer_step.type.unsign.max - csi->chunk_step->integer_step.type.unsign.cursor ) <= csi->chunk_step->integer_step.step
               )
             )
      )) ||
        ( ! csi->chunk_step->integer_step.is_unsigned && (csi->chunk_step->integer_step.type.sign.cursor < csi->chunk_step->integer_step.type.sign.max
          && (
               ( csi->status == DUMPING_CHUNK && gint64_abs(csi->chunk_step->integer_step.type.sign.max - csi->chunk_step->integer_step.type.sign.cursor) <= csi->chunk_step->integer_step.step
               )
             )
           )
  )) );
  */
  /*
  || ( csi->chunk_step->integer_step.is_step_fixed_length && csi->chunk_step->integer_step.step > 0 && (
(
  csi->chunk_step->integer_step.is_unsigned && csi->chunk_step->integer_step.type.unsign.max / csi->chunk_step->integer_step.step > csi->chunk_step->integer_step.type.unsign.min / csi->chunk_step->integer_step.step + 1
)||
(
 !csi->chunk_step->integer_step.is_unsigned && csi->chunk_step->integer_step.type.sign.max   / csi->chunk_step->integer_step.step > csi->chunk_step->integer_step.type.sign.min   / csi->chunk_step->integer_step.step + 1
)

) );*/
}

void update_where_on_integer_step(struct chunk_step_item *csi);

struct chunk_step_item *clone_chunk_step_item(struct chunk_step_item *csi)
{
  struct chunk_step_item *new_csi = new_integer_step_item(csi->include_null, csi->prefix, csi->field, csi->chunk_step->integer_step.is_unsigned, csi->chunk_step->integer_step.type, csi->deep, csi->chunk_step->integer_step.is_step_fixed_length, csi->chunk_step->integer_step.step, csi->chunk_step->integer_step.min_chunk_step_size, csi->chunk_step->integer_step.max_chunk_step_size, csi->part, csi->chunk_step->integer_step.check_min, csi->chunk_step->integer_step.check_max, NULL, csi->position, csi->multicolumn, 0);
  new_csi->chunk_step->integer_step.rows_per_chunk = csi->chunk_step->integer_step.rows_per_chunk;
  return new_csi;
}

// Its worker has not reached the step yet, and only then it will be known if
// its rows have to be split, by this column or by the next one. With --use-defer it can not be
// waited for: the workers start with the chunks once all of them are assigned
static gboolean may_be_split_by_its_worker(struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  return !use_defer && ics->rows_per_chunk > 0 && csi->next == NULL && csi->status == ASSIGNED && !is_empty_range(ics) && !is_splitable(csi);
}

static struct chunk_step_item *get_first_column_item(struct chunk_step_item *csi)
{
  while (csi->parent)
    csi = csi->parent;
  return csi;
}

/* new_csi was split from csi. If they are on the second column of the key, or
 * a later one, new_csi needs its own copy of the items of the columns before,
 * which are on a single value. Returns the item of the first column: it is the
 * one with the number of the file, so the split is counted on it, as
 * split_chunk_step() does: the new half has the bit of the current depth set.
 * The mutexes of csi and of the item of its first column are LOCKED */
static struct chunk_step_item *clone_parents_and_set_part(struct chunk_step_item *csi, struct chunk_step_item *new_csi)
{
  struct chunk_step_item *first = get_first_column_item(csi);
  // split_chunk_step() has already done it on the first column
  if (first == csi)
    return new_csi;
  for (struct chunk_step_item *parent = csi->parent; parent; parent = parent->parent)
  {
    struct chunk_step_item *new_parent = clone_chunk_step_item(parent);
    new_parent->chunk_step->integer_step.check_min = FALSE;
    new_parent->chunk_step->integer_step.check_max = FALSE;
    g_string_assign(new_parent->where, parent->where->str);
    new_parent->status = ASSIGNED;
    new_parent->next = new_csi;
    new_csi->prefix = new_parent->where;
    new_csi->parent = new_parent;
    new_csi = new_parent;
  }
  new_csi->part = get_part_of_new_half(first);
  first->deep++;
  new_csi->deep = first->deep;
  return new_csi;
}

// dbt->chunks_mutex is LOCKED
struct chunk_step_item *get_next_integer_chunk(struct db_table *dbt)
{
  trace("Evaluating if chunk is available on `%s`.`%s`", dbt->database->source_database, dbt->table);
  struct chunk_step_item *csi = NULL, *new_csi = NULL, *new_csi_next = NULL, *found = NULL;
  GList                  *busy = NULL;
  if (dbt->chunks != NULL)
  {
    csi = (struct chunk_step_item *)g_async_queue_try_pop(dbt->chunks_queue);
    while (csi != NULL)
    {
      // Held by the worker that dumps it, while it queries the server
      if (!g_mutex_trylock(csi->mutex))
      {
        busy = g_list_prepend(busy, csi);
        goto next_csi;
      }
      if (csi->status == UNASSIGNED)
      {
        csi->status = ASSIGNED;
        g_async_queue_push(dbt->chunks_queue, csi);
        g_mutex_unlock(csi->mutex);
        found = csi;
        goto done;
      }
      if (csi->status == UNSPLITTABLE)
      {
        if (csi->next)
          g_async_queue_push(dbt->chunks_queue, csi);
        goto end;
      }
      if (csi->status == COMPLETED)
      {
        goto end;
      }
      // There are no more numbers for its files. With a fixed step they come
      // from the values
      if (csi->deep >= MAX_SPLIT_DEPTH && !csi->chunk_step->integer_step.is_step_fixed_length)
      {
        csi->status = UNSPLITTABLE;
        goto end;
      }
      if (may_be_split_by_its_worker(csi))
      {
        g_mutex_unlock(csi->mutex);
        busy = g_list_prepend(busy, csi);
        goto next_csi;
      }
      if (is_last_step(csi) || !is_splitable(csi))
      {
        trace("Last chunk on step in `%s`.`%s` assigned with where: %s", dbt->database->source_database, dbt->table, csi->where->str);
        if (csi->multicolumn && csi->next && csi->next->chunk_type == INTEGER)
        {
          trace("Multicolumn table checking next");

          if (!g_mutex_trylock(csi->next->mutex))
          {
            g_mutex_unlock(csi->mutex);
            busy = g_list_prepend(busy, csi);
            goto next_csi;
          }
          if (csi->next->status == UNSPLITTABLE || csi->next->status == COMPLETED)
          {
            trace("Multicolumn table is not splittable: %d Ref: COMPLETED=%d", csi->next->status, COMPLETED);
            csi->status = UNSPLITTABLE;
            g_mutex_unlock(csi->next->mutex);
            goto end;
          }
          if (may_be_split_by_its_worker(csi->next))
          {
            g_mutex_unlock(csi->next->mutex);
            g_mutex_unlock(csi->mutex);
            busy = g_list_prepend(busy, csi);
            goto next_csi;
          }
          if (!is_splitable(csi->next))
          {
            trace("Multicolumn table is not splittable");
            csi->next->status = UNSPLITTABLE;
            g_mutex_unlock(csi->next->mutex);
            goto end;
          }

          new_csi_next = split_chunk_step(csi->next);

          if (new_csi_next)
          {
            trace("Multicolumn table is splittable");
            if (csi->chunk_step->integer_step.rows_per_chunk > 0)
              new_csi = clone_parents_and_set_part(csi->next, new_csi_next);
            else
            {
              new_csi_next->multicolumn = FALSE;
              new_csi = clone_chunk_step_item(csi);
              new_csi->part = get_part_of_new_half(csi);
              csi->deep++;
              new_csi->deep = csi->deep;
              update_where_on_integer_step(new_csi);

              new_csi->next = new_csi_next;

              new_csi->next->prefix = new_csi->where;
            }
            new_csi->status = ASSIGNED;
            // Perf: Use g_list_prepend (O(1)) instead of g_list_append (O(n))
            dbt->chunks = g_list_prepend(dbt->chunks, new_csi);
            g_async_queue_push(dbt->chunks_queue, csi);
            g_async_queue_push(dbt->chunks_queue, new_csi);
            g_mutex_unlock(csi->next->mutex);
            g_mutex_unlock(csi->mutex);
            found = new_csi;
            goto done;
          }
          else
          {
            trace("Multicolumn table: not able to split?");
          }
          g_mutex_unlock(csi->next->mutex);
        }
        csi->status = UNSPLITTABLE;
        goto end;
      }

      // it should be splittable, let's do it
      new_csi = split_chunk_step(csi);
      if (new_csi)
      {
        if (new_csi->chunk_step->integer_step.is_unsigned)
          trace("Multicolumn table splited min: %lld max: %lld ", new_csi->chunk_step->integer_step.type.unsign.min, new_csi->chunk_step->integer_step.type.unsign.max);
        else
          trace("Multicolumn table splited min: %lld max: %lld ", new_csi->chunk_step->integer_step.type.sign.min, new_csi->chunk_step->integer_step.type.sign.max);
        // Perf: Use g_list_prepend (O(1)) instead of g_list_append (O(n))
        dbt->chunks = g_list_prepend(dbt->chunks, new_csi);
        g_async_queue_push(dbt->chunks_queue, csi);
        g_async_queue_push(dbt->chunks_queue, new_csi);
        g_mutex_unlock(csi->mutex);
        found = new_csi;
        goto done;
      }

    end:
      g_mutex_unlock(csi->mutex);
    next_csi:
      csi = (struct chunk_step_item *)g_async_queue_try_pop(dbt->chunks_queue);
    }
  }
done:
  requeue_busy_chunk_step_items(dbt, busy);
  return found;
}

gboolean refresh_integer_min_max(MYSQL *conn, struct db_table *dbt, struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  gchar               *query = NULL;
  /* Get minimum/maximum */

  MYSQL_RES *minmax = m_store_result(conn, query = g_strdup_printf("SELECT %s MIN(%s%s%s),MAX(%s%s%s) FROM %s%s%s.%s%s%s%s%s", is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "", identifier_quote_character_str, csi->field, identifier_quote_character_str, identifier_quote_character_str, csi->field, identifier_quote_character_str, identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str, csi->prefix ? " WHERE " : "", csi->prefix ? csi->prefix->str : ""), m_critical, "Query to get a new min and max failed", NULL);
  trace("refresh_integer_min_max: %s", query);
  g_free(query);

  if (!minmax)
  {
    return FALSE;
  }

  MYSQL_ROW row = mysql_fetch_row(minmax);
  if (row == NULL || row[0] == NULL || row[1] == NULL)
  {
    mysql_free_result(minmax);
    return FALSE;
  }

  if (ics->is_unsigned)
  {
    guint64 nmin = strtoull(row[0], NULL, 10);
    guint64 nmax = strtoull(row[1], NULL, 10);
    ics->type.unsign.min = nmin;
    ics->type.unsign.max = nmax;
  }
  else
  {
    gint64 nmin = strtoll(row[0], NULL, 10);
    gint64 nmax = strtoll(row[1], NULL, 10);
    ics->type.sign.min = nmin;
    ics->type.sign.max = nmax;
  }
  csi->include_null = TRUE;
  mysql_free_result(minmax);
  return TRUE;
}

static gboolean update_integer_min(MYSQL *conn, struct db_table *dbt, struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  gchar               *query = NULL;

  GString *where = get_where_from_csi(csi);

  MYSQL_RES *min = m_store_result(conn, query = g_strdup_printf("SELECT %s %s%s%s FROM %s%s%s.%s%s%s WHERE %s ORDER BY %s%s%s ASC LIMIT 1", is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "", identifier_quote_character_str, csi->field, identifier_quote_character_str, identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str, where->str, identifier_quote_character_str, csi->field, identifier_quote_character_str), m_critical, "Query to get a new min failed", NULL);
  g_string_free(where, TRUE);
  g_free(query);

  if (!min)
    return FALSE;

  MYSQL_ROW row = mysql_fetch_row(min);

  if (row == NULL || row[0] == NULL)
  {
    mysql_free_result(min);
    return FALSE;
  }

  if (ics->is_unsigned)
  {
    guint64 nmin = strtoull(row[0], NULL, 10);
    ics->type.unsign.min = nmin;
  }
  else
  {
    gint64 nmin = strtoll(row[0], NULL, 10);
    ics->type.sign.min = nmin;
  }

  mysql_free_result(min);
  return TRUE;
}

static gboolean update_integer_max(MYSQL *conn, struct db_table *dbt, struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  gchar               *query = NULL;

  GString *where = get_where_from_csi(csi);

  MYSQL_RES *max = m_store_result(conn, query = g_strdup_printf("SELECT %s %s%s%s FROM %s%s%s.%s%s%s WHERE %s ORDER BY %s%s%s DESC LIMIT 1", is_mysql_like() ? "/*!40001 SQL_NO_CACHE */" : "", identifier_quote_character_str, csi->field, identifier_quote_character_str, identifier_quote_character_str, dbt->database->source_database, identifier_quote_character_str, identifier_quote_character_str, dbt->table, identifier_quote_character_str, where->str, identifier_quote_character_str, csi->field, identifier_quote_character_str), m_critical, "Query to get a new max failed", NULL);
  g_string_free(where, TRUE);
  g_free(query);

  if (!max)
    goto cleanup;

  MYSQL_ROW row = mysql_fetch_row(max);
  if (row == NULL || row[0] == NULL)
  {
  cleanup:
    if (ics->is_unsigned)
    {
      ics->type.unsign.max = ics->type.unsign.min;
    }
    else
    {
      ics->type.sign.max = ics->type.sign.min;
    }

    if (max)
      mysql_free_result(max);
    return FALSE;
  }

  if (ics->is_unsigned)
  {
    guint64 nmax = strtoull(row[0], NULL, 10);
    ics->type.unsign.max = nmax;
  }
  else
  {
    gint64 nmax = strtoll(row[0], NULL, 10);
    ics->type.sign.max = nmax;
  }

  mysql_free_result(max);
  return TRUE;
}

static gboolean is_last(struct chunk_step_item *csi)
{
  g_mutex_lock(csi->mutex);
  gboolean r =
      csi->chunk_step->integer_step.is_unsigned ? csi->chunk_step->integer_step.type.unsign.cursor == csi->chunk_step->integer_step.type.unsign.max : csi->chunk_step->integer_step.type.sign.cursor == csi->chunk_step->integer_step.type.sign.max;
  g_mutex_unlock(csi->mutex);
  return r;
}

// Reduces the step until its chunk has about rows_per_chunk rows. If a single
// value has more than that, sets csi->next to split it by the next column.
// csi->mutex is LOCKED
static void fit_step_to_rows_per_chunk(struct thread_data *td, struct db_table *dbt, struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  // With a fixed --rows, each item ends as one chunk: try first with all of it
  if (dbt->is_fixed_length)
  {
    ics->step = distance_to_max(ics, FALSE);
    if (ics->step < G_MAXUINT64)
      ics->step++;
  }
  for (guint splits = 0;; splits++)
  {
    set_cursor_by_step(ics, ics->step);
    // The values of the chunk, minus one: + 1 can overflow
    guint64 distance = ics->is_unsigned ? ics->type.unsign.cursor - ics->type.unsign.min : signed_distance(ics->type.sign.min, ics->type.sign.cursor);
    if (distance == 0 && !csi->multicolumn)
      return;
    update_where_on_integer_step(csi);
    guint64 rows = check_row_count ? get_rows_from_count(td->thrconn, dbt, csi->where) : get_rows_from_explain(td->thrconn, dbt, csi->where, csi->field);
    trace("Thread %d: I-Chunk 2: ~%" G_GUINT64_FORMAT " rows of %" G_GUINT64_FORMAT " with step %" G_GUINT64_FORMAT " on %s", td->thread_id, rows, ics->rows_per_chunk, ics->step, csi->where->str);
    if (distance == 0)
    {
      if (rows > ics->rows_per_chunk)
      {
        // get_next_integer_chunk() relies on it: with a next, the cursor is
        // on a single value
        ics->step = 1;
        csi->next = initialize_chunk_step_item(td->thrconn, dbt, csi->position + 1, rows, ics->rows_per_chunk, csi->where);
        if (csi->next)
        {
          csi->next->status = ASSIGNED;
          csi->next->parent = csi;
        }
      }
      return;
    }
    // The estimation is not exact: do not cut a chunk in two for a few rows
    if (rows <= ics->rows_per_chunk + ics->rows_per_chunk / 2)
      return;
    if (max_split_of_step_in_integer_chunk != 0 && splits >= max_split_of_step_in_integer_chunk)
      return;
    if (splits == 0 && dbt->is_fixed_length)
      ics->step = get_step_for_rows(distance, rows, ics->rows_per_chunk);
    else
    {
      guint64 last_value = MIN(ics->step - 1, distance);
      ics->step = last_value / 2 + last_value % 2;
    }
  }
}

/* With a fixed --rows each chunk has its own file, so the item is split until
 * it only has the current chunk, and each split sets the number of its file.
 * It is split by halves, as a split for each chunk would run out of bits. The
 * items that are split off are UNASSIGNED: get_next_integer_chunk() gives them
 * to other threads, and this job dumps the ones that nobody took.
 * csi->mutex is LOCKED */
static void split_off_remaining_chunks(struct table_job *tj, struct chunk_step_item *csi)
{
  struct integer_step    *ics = &(csi->chunk_step->integer_step);
  struct chunk_step_item *first = get_first_column_item(csi);
  while (distance_to_max(ics, TRUE) > 0)
  {
    // The chunk builder never waits for a step while it holds another one
    if (first != csi)
      g_mutex_lock(first->mutex);
    struct chunk_step_item *new_csi = NULL;
    // There are no more bits for the numbers: dump all the rest in this chunk
    if (first->deep >= MAX_SPLIT_DEPTH)
    {
      ics->step = G_MAXUINT64;
      set_cursor_by_step(ics, ics->step);
      if (csi->next)
      {
        free_integer_step_item(csi->next);
        csi->next = NULL;
      }
    }
    else
    {
      new_csi = clone_parents_and_set_part(csi, split_chunk_step(csi));
      new_csi->status = UNASSIGNED;
    }
    if (first != csi)
      g_mutex_unlock(first->mutex);
    if (new_csi)
    {
      tj->own_chunks = g_list_prepend(tj->own_chunks, new_csi);
      g_mutex_lock(tj->dbt->chunks_mutex);
      tj->dbt->chunks = g_list_prepend(tj->dbt->chunks, new_csi);
      g_async_queue_push(tj->dbt->chunks_queue, new_csi);
      g_mutex_unlock(tj->dbt->chunks_mutex);
      // A split of a range without rows would waste a bit: continue only up to
      // the last row before the new item
      update_integer_max(tj->td->thrconn, tj->dbt, csi);
      if (ics->is_unsigned)
        ics->type.unsign.cursor = MIN(ics->type.unsign.cursor, ics->type.unsign.max);
      else
        ics->type.sign.cursor = MIN(ics->type.sign.cursor, ics->type.sign.max);
    }
  }
}

// Dumps the current chunk of a column that is split by rows, and prepares the
// size of the next one
static void write_row_based_chunk(struct table_job *tj, struct chunk_step_item *csi)
{
  struct integer_step *ics = &(csi->chunk_step->integer_step);
  if (tj->dbt->is_fixed_length)
  {
    // The only chunk of the item
    close_table_job_files(tj);
    tj->part = get_first_column_item(csi)->part;
    write_table_job_into_file(tj);
    return;
  }
  gint64 from_time = g_get_monotonic_time();
  write_table_job_into_file(tj);
  gint64 seconds = (g_get_monotonic_time() - from_time) / G_TIME_SPAN_SECOND;

  g_mutex_lock(csi->mutex);
  if (tj->num_rows_of_last_run == 0)
    ics->check_min = TRUE;
  else
  {
    ics->rows_per_chunk = seconds > 0 ? tj->num_rows_of_last_run * max_time_per_select / seconds : ics->rows_per_chunk * 2;
    if (ics->max_chunk_step_size != 0 && ics->rows_per_chunk > ics->max_chunk_step_size)
      ics->rows_per_chunk = ics->max_chunk_step_size;
    ics->rows_per_chunk = MAX(ics->rows_per_chunk, MAX(ics->min_chunk_step_size, 1));
  }
  if (tj->num_rows_of_last_run < ics->rows_per_chunk / 2 && ics->step <= G_MAXUINT64 / 2)
    ics->step *= 2;
  g_mutex_unlock(csi->mutex);
}

guint process_integer_chunk_step(struct table_job *tj, struct chunk_step_item *csi)
{
  struct thread_data *td = tj->td;
  union chunk_step   *cs = csi->chunk_step;

  check_pause_resume(td);
  if (shutdown_triggered)
  {
    return 1;
  }

  // Stage 1: Update min and max if needed

  g_mutex_lock(csi->mutex);

  csi->status = DUMPING_CHUNK;

  gboolean c_min = TRUE, c_max = TRUE;

  if (!cs->integer_step.is_step_fixed_length)
  {
    if (cs->integer_step.check_max)
    {
      trace("Thread %d: I-Chunk 1: Updating MAX", td->thread_id);
      if (cs->integer_step.is_unsigned)
        trace("Thread %d: I-Chunk 1: Updating MAX: %ld", td->thread_id, cs->integer_step.type.unsign.max);
      else
        trace("Thread %d: I-Chunk 1: Updating MAX: %ld", td->thread_id, cs->integer_step.type.sign.max);
      c_max = update_integer_max(td->thrconn, tj->dbt, csi);
      if (c_max)
      {
        if (cs->integer_step.is_unsigned)
          trace("Thread %d: I-Chunk 1: New MAX: %ld", td->thread_id, cs->integer_step.type.unsign.max);
        else
          trace("Thread %d: I-Chunk 1: New MAX: %ld", td->thread_id, cs->integer_step.type.sign.max);
      }
      else
      {
        if (cs->integer_step.is_unsigned)
          trace("Thread %d: I-Chunk 1: No new MAX found, keeping: %ld", td->thread_id, cs->integer_step.type.unsign.max);
        else
          trace("Thread %d: I-Chunk 1: No new MAX found, keeping: %ld", td->thread_id, cs->integer_step.type.sign.max);
      }
      cs->integer_step.check_max = FALSE;
    }
    if (cs->integer_step.check_min)
    {
      if (cs->integer_step.is_unsigned)
        trace("Thread %d: I-Chunk 1: Updating MIN: %ld", td->thread_id, cs->integer_step.type.unsign.min);
      else
        trace("Thread %d: I-Chunk 1: Updating MIN: %ld", td->thread_id, cs->integer_step.type.sign.min);
      c_min = update_integer_min(td->thrconn, tj->dbt, csi);
      if (c_min)
      {
        if (cs->integer_step.is_unsigned)
          trace("Thread %d: I-Chunk 1: New MIN: %ld", td->thread_id, cs->integer_step.type.unsign.min);
        else
          trace("Thread %d: I-Chunk 1: New MIN: %ld", td->thread_id, cs->integer_step.type.sign.min);
      }
      else
      {
        if (cs->integer_step.is_unsigned)
          trace("Thread %d: I-Chunk 1: No new MIN found, keeping: %ld", td->thread_id, cs->integer_step.type.unsign.min);
        else
          trace("Thread %d: I-Chunk 1: No new MIN found, keeping: %ld", td->thread_id, cs->integer_step.type.sign.min);
      }
      cs->integer_step.check_min = FALSE;
    }
    if (!c_min && (!c_max || cs->integer_step.rows_per_chunk > 0))
    {
      trace("Thread %d: I-Chunk 1: both min and max doesn't exists. No need to continue with this job", td->thread_id);
      set_integer_step_finished(&cs->integer_step);
      if (csi->position == 0)
        close_table_job_files(tj);
      goto end_process;
    }

    if (cs->integer_step.rows_in_explain == 0 && cs->integer_step.rows_per_chunk == 0)
    {
      GString *_where = get_where_from_csi(csi);
      cs->integer_step.rows_in_explain = get_rows_from_explain(td->thrconn, tj->dbt, _where, csi->field);
      trace("Thread %d: I-Chunk 1: We calculated rows %" G_GUINT64_FORMAT " for %s", td->thread_id, cs->integer_step.rows_in_explain, _where->str);
      g_string_free(_where, TRUE);
    }
  }
  else if (cs->integer_step.check_min)
  {
    // The last chunk had no rows: instead of a query for each of the empty
    // chunks up to the next value, continue from the chunk of that value
    // (#2466)
    cs->integer_step.check_min = FALSE;
    if (!update_integer_min(td->thrconn, tj->dbt, csi))
    {
      trace("Thread %d: I-Chunk 1: No more rows on the fixed step", td->thread_id);
      set_integer_step_finished(&cs->integer_step);
      goto end_process;
    }
  }
  trace("Thread %d: I-Chunk 1: step %d rows %d", td->thread_id, cs->integer_step.step, cs->integer_step.rows_in_explain);
  // Stage 2: Setting the step size if multicolumn pk is found

  if (cs->integer_step.rows_per_chunk > 0)
  {
    if (csi->next == NULL)
    {
      fit_step_to_rows_per_chunk(td, tj->dbt, csi);
      if (tj->dbt->is_fixed_length)
        split_off_remaining_chunks(tj, csi);
    }
  }
  else if (tj->dbt->multicolumn && csi->multicolumn && csi->next == NULL && !cs->integer_step.is_step_fixed_length)
  {
    guint64 integer_step_step = cs->integer_step.step;
    guint   local_max_split_of_step_in_integer_chunk = 0;
  retry:
    // We are setting cursor to build the WHERE clause for the EXPLAIN which can change the step size
    set_cursor_by_step(&cs->integer_step, integer_step_step);
    if (cs->integer_step.is_unsigned)
      trace("Thread %d: I-Chunk 2: cs->integer_step.type.unsign.cursor: %lld", td->thread_id, cs->integer_step.type.unsign.cursor);
    else
      trace("Thread %d: I-Chunk 2: cs->integer_step.type.sign.cursor: %lld", td->thread_id, cs->integer_step.type.sign.cursor);
    update_where_on_integer_step(csi);
    guint64 rows = check_row_count ? get_rows_from_count(td->thrconn, tj->dbt, csi->where) : get_rows_from_explain(td->thrconn, tj->dbt, csi->where, csi->field);
    trace("Thread %d: I-Chunk 2: multicolumn and next == NULL with rows: %lld", td->thread_id, rows);

    // The values from the minimum to the cursor, minus one: + 1 can overflow
    guint64 tmpstep = csi->chunk_step->integer_step.is_unsigned ? csi->chunk_step->integer_step.type.unsign.cursor - csi->chunk_step->integer_step.type.unsign.min : signed_distance(csi->chunk_step->integer_step.type.sign.min, csi->chunk_step->integer_step.type.sign.cursor);
    if (integer_step_step > 0 && integer_step_step - 1 > tmpstep)
      integer_step_step = tmpstep + 1;

    if (integer_step_step > 1)
    {
      // rows / num_threads > integer_step_step
      if (rows > tj->dbt->min_chunk_step_size && (rows > cs->integer_step.step || (tj->num_rows_of_last_run > 0 && rows / 100 > tj->num_rows_of_last_run)))
      {
        trace("Thread %d: I-Chunk 2: integer_step.step>1 then retrying", td->thread_id);
        integer_step_step = integer_step_step / 2;
        local_max_split_of_step_in_integer_chunk++;
        if (max_split_of_step_in_integer_chunk == 0 || local_max_split_of_step_in_integer_chunk <= max_split_of_step_in_integer_chunk)
          goto retry;
      }
      trace("Thread %d: I-Chunk 2: integer_step.step>1 not retrying as rows %lld <=  step %lld and integer_step_step: %lld or max_split_of_step_in_integer_chunk reached to %d of %d", td->thread_id, rows, cs->integer_step.step, integer_step_step, local_max_split_of_step_in_integer_chunk, max_split_of_step_in_integer_chunk);
      //      cs->integer_step.step=integer_step_step;
    }
    else
    {
      // at this poing cs->integer_step.step == 1 always
      cs->integer_step.step = 1;
      if (cs->integer_step.is_unsigned)
      {
        trace("Thread %d: I-Chunk 2: integer_step.step==1 min: %" G_GUINT64_FORMAT " | max: %" G_GUINT64_FORMAT, td->thread_id, csi->chunk_step->integer_step.type.unsign.min, csi->chunk_step->integer_step.type.unsign.max);
      }
      else
      {
        trace("Thread %d: I-Chunk 2: integer_step.step==1 min: %" G_GINT64_FORMAT " | max: %" G_GINT64_FORMAT, td->thread_id, csi->chunk_step->integer_step.type.sign.min, csi->chunk_step->integer_step.type.sign.max);
      }
      if (rows > tj->dbt->min_chunk_step_size)
      {
        csi->next = initialize_chunk_step_item(td->thrconn, tj->dbt, csi->position + 1, rows, 0, csi->where);
        if (csi->next)
        {
          csi->next->multicolumn = FALSE;
          trace("Thread %d: I-Chunk 2: New next with where %s | rows: %lld", td->thread_id, csi->where->str, rows);
        }
      }
      else
      {
        trace("Thread %d: I-Chunk 2: multicolumn=FALSE", td->thread_id);
        csi->multicolumn = FALSE;
      }
    }
  }

  trace("Thread %d: I-Chunk 2-3: step %lld ", td->thread_id, cs->integer_step.step);

  // Stage 3: Setting cursor based on the step size
  set_cursor_by_step(&cs->integer_step, cs->integer_step.step);
  if (cs->integer_step.is_unsigned)
  {
    if (cs->integer_step.type.unsign.cursor < cs->integer_step.type.unsign.min)
      g_error("Thread %d: I-Chunk 3: integer_step.type.unsign.cursor: %" G_GUINT64_FORMAT "  | integer_step.type.unsign.min %" G_GUINT64_FORMAT "  | cs->integer_step.type.unsign.max : %" G_GUINT64_FORMAT " | cs->integer_step.step %" G_GUINT64_FORMAT, td->thread_id, cs->integer_step.type.unsign.cursor, cs->integer_step.type.unsign.min, cs->integer_step.type.unsign.max, cs->integer_step.step);

    g_assert(cs->integer_step.type.unsign.cursor >= cs->integer_step.type.unsign.min);
  }
  else
  {
    if (cs->integer_step.type.sign.cursor < cs->integer_step.type.sign.min)
      g_error("Thread %d: I-Chunk 3: integer_step.type.sign.cursor: %" G_GINT64_FORMAT "  | integer_step.type.sign.min %" G_GINT64_FORMAT "  | cs->integer_step.type.sign.max : %" G_GINT64_FORMAT " | cs->integer_step.step %" G_GUINT64_FORMAT, td->thread_id, cs->integer_step.type.sign.cursor, cs->integer_step.type.sign.min, cs->integer_step.type.sign.max, cs->integer_step.step);

    g_assert(cs->integer_step.type.sign.cursor >= cs->integer_step.type.sign.min);
  }
  cs->integer_step.estimated_remaining_steps = cs->integer_step.step > 0 ? distance_to_max(&cs->integer_step, TRUE) / cs->integer_step.step : 1;

  if (csi->next != NULL && csi->status == UNSPLITTABLE)
  {
    // Could be possible that in previous iteration on a multicolumn table, the status changed ot UNSPLITTABLE, but on next iteration could be possible
    // to be splittable, that is why we need to change back to ASSIGNED
    csi->status = ASSIGNED;
  }

  g_mutex_unlock(csi->mutex);

  update_estimated_remaining_chunks_on_dbt(tj->dbt);

  // Step 4: Executing query and writing data
  update_where_on_integer_step(csi);
  if (csi->prefix)
    trace("Thread %d: I-Chunk 4: PREFIX: %s WHERE: %s", td->thread_id, csi->prefix->str, csi->where->str);
  else
    trace("Thread %d: I-Chunk 4: WHERE: %s", td->thread_id, csi->where->str);

  if (csi->next != NULL)
  {
    trace("Thread %d: I-Chunk 4: going down", td->thread_id);
    // Multi column
    if (csi->next->needs_refresh)
      if (!refresh_integer_min_max(td->thrconn, tj->dbt, csi->next))
      {
        trace("Thread %d: I-Chunk 4: No min and max found", td->thread_id);
        goto update_min;
      }

    csi->next->chunk_functions.process(tj, csi->next);
    csi->next->needs_refresh = TRUE;
    // The next value continues with the size that the last chunks reached
    if (cs->integer_step.rows_per_chunk > 0)
    {
      g_mutex_lock(csi->mutex);
      cs->integer_step.rows_per_chunk = csi->next->chunk_step->integer_step.rows_per_chunk;
      g_mutex_unlock(csi->mutex);
    }
  }
  else
  {
    g_string_set_size(tj->where, 0);
    g_string_append(tj->where, csi->where->str);
    trace("Thread %d: I-Chunk 4: WHERE in TJ: %s", td->thread_id, tj->where->str);

    if (cs->integer_step.rows_per_chunk > 0)
      write_row_based_chunk(tj, csi);
    else if (cs->integer_step.is_step_fixed_length)
    {
      tj->part = fixed_step_part(&cs->integer_step);
      trace("Thread %d: I-Chunk 4: part updated to %d | %d | %d", td->thread_id, tj->part, cs->integer_step.type.sign.min, cs->integer_step.step);
      close_table_job_files(tj);
      write_table_job_into_file(tj);
      if (tj->num_rows_of_last_run == 0)
      {
        g_mutex_lock(csi->mutex);
        cs->integer_step.check_min = TRUE;
        g_mutex_unlock(csi->mutex);
      }
    }
    else if (is_last(csi))
    {
      trace("Thread %d: I-Chunk 4: Last chunk on `%s`.`%s` no need to calculate anything else after finish", td->thread_id, tj->dbt->database->source_database, tj->dbt->table);
      write_table_job_into_file(tj);
    }
    else
    {
      // Perf: Use g_get_monotonic_time() instead of GDateTime to eliminate allocations
      // Both return microseconds - direct subtraction works
      gint64 from_time = g_get_monotonic_time();
      write_table_job_into_file(tj);
      gint64 to_time = g_get_monotonic_time();

      // Step 4.1: Updating Step length
      // g_get_monotonic_time is in microseconds, that is why we need to divide by G_TIME_SPAN_SECOND, as we compare in seconds
      GTimeSpan diff = (to_time - from_time) / G_TIME_SPAN_SECOND;  // Zero allocation, same precision
      g_mutex_lock(csi->mutex);

      // Let's calculate last run
      //
      // and we also going to calculate the average
      //
      // if last_run is above, then we use it
      // if it is not, we use the average
      //      cs->integer_step.rows_in_explain
      //      tj->num_rows_of_last_run

      if (cs->integer_step.rows_in_explain > tj->num_rows_of_last_run)
        cs->integer_step.rows_in_explain -= tj->num_rows_of_last_run;
      else
        cs->integer_step.rows_in_explain = 0;
      if (diff > 0 && tj->num_rows_of_last_run > 0)
      {
        cs->integer_step.step = tj->num_rows_of_last_run * max_time_per_select / diff;
        trace("Thread %d: I-Chunk 4: Step size on `%s`.`%s` is %ld  ( %ld %ld)", td->thread_id, tj->dbt->database->source_database, tj->dbt->table, cs->integer_step.step, tj->num_rows_of_last_run, diff);
      }
      else
      {
        cs->integer_step.step *= 2;
        cs->integer_step.check_min = TRUE;
        trace("Thread %d: I-Chunk 4: During last query we get zero rows, duplicating the step size to %ld", td->thread_id, cs->integer_step.step);
      }

      cs->integer_step.step = csi->chunk_step->integer_step.max_chunk_step_size != 0 && cs->integer_step.step > csi->chunk_step->integer_step.max_chunk_step_size ? csi->chunk_step->integer_step.max_chunk_step_size : cs->integer_step.step;

      cs->integer_step.step = csi->chunk_step->integer_step.min_chunk_step_size != 0 && cs->integer_step.step < csi->chunk_step->integer_step.min_chunk_step_size ? csi->chunk_step->integer_step.min_chunk_step_size : cs->integer_step.step;

      //      trace("After checking: %ld == %ld | max_integer_chunk_step_size=%ld | min_integer_chunk_step_size=%ld", ant, cs->integer_step.step, max_integer_chunk_step_size, min_integer_chunk_step_size);
      g_mutex_unlock(csi->mutex);
    }
  }

// Step 5: Updating min
update_min:
  g_mutex_lock(csi->mutex);
  if (csi->status != COMPLETED)
    csi->status = ASSIGNED;
  // cursor + 1 overflows when the cursor is the maximum of its type
  if (cs->integer_step.is_unsigned ? cs->integer_step.type.unsign.cursor >= cs->integer_step.type.unsign.max : cs->integer_step.type.sign.cursor >= cs->integer_step.type.sign.max)
  {
    trace("Thread %d: I-Chunk 5: The cursor reached the maximum", td->thread_id);
    set_integer_step_finished(&cs->integer_step);
  }
  else if (cs->integer_step.is_unsigned)
    cs->integer_step.type.unsign.min = cs->integer_step.type.unsign.cursor + 1;
  else
    cs->integer_step.type.sign.min = cs->integer_step.type.sign.cursor + 1;

  // Step 6: Updating step again

  if (!cs->integer_step.is_step_fixed_length && !is_empty_range(&cs->integer_step))
  {
    // The values from the minimum to the maximum, minus one: + 1 can overflow
    guint64 tmpstep = distance_to_max(&cs->integer_step, FALSE);

    trace("Thread %d: I-Chunk 5: integer_step.type.sign.cursor: %" G_GINT64_FORMAT "  | integer_step.type.sign.min %" G_GINT64_FORMAT "  | cs->integer_step.type.sign.max : %" G_GINT64_FORMAT " | cs->integer_step.step %ld | tmpstep: %d", td->thread_id, cs->integer_step.type.sign.cursor, cs->integer_step.type.sign.min, cs->integer_step.type.sign.max, cs->integer_step.step, tmpstep);
    if (cs->integer_step.step > 0 && cs->integer_step.step - 1 > tmpstep)
      cs->integer_step.step = tmpstep + 1;
  }

end_process:

  if (csi->position == 0)
    csi->multicolumn = tj->dbt->multicolumn;

  if (csi->next != NULL)
  {
    free_integer_step_item(csi->next);
    csi->next = NULL;
  }
  g_mutex_unlock(csi->mutex);
  return 0;
}

static void process_integer_chunk_item(struct table_job *tj, struct chunk_step_item *csi)
{
  struct thread_data *td = tj->td;
  struct db_table    *dbt = tj->dbt;
  union chunk_step   *cs = csi->chunk_step;

  // First step, we need this to process the one time prefix
  g_string_set_size(tj->where, 0);
  if (process_integer_chunk_step(tj, csi))
  {
    if (machine_log_json_enabled())
    {
      gchar *thread_id = g_strdup_printf("%u", td->thread_id);
      machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
          "MESSAGE", "dump job cancelled",
          "EVENT", "dump_job",
          "PHASE", "dump_data",
          "STATUS", "cancelled",
          "THREAD_ID", thread_id,
          "DB", dbt->database->source_database,
          "TABLE", dbt->table,
          NULL);
      g_free(thread_id);
    }
    else
    {
      g_message("Thread %d: Job has been cancelled", td->thread_id);
    }
    return;
  }
  g_atomic_int_inc(dbt->chunks_completed);

  csi->include_null = FALSE;

  // Processing the remaining steps
  g_mutex_lock(csi->mutex);
  while (
      (cs->integer_step.is_unsigned && cs->integer_step.type.unsign.min <= cs->integer_step.type.unsign.max) || (!cs->integer_step.is_unsigned && cs->integer_step.type.sign.min <= cs->integer_step.type.sign.max))
  {
    g_mutex_unlock(csi->mutex);
    g_string_set_size(tj->where, 0);
    if (process_integer_chunk_step(tj, csi))
    {
      if (machine_log_json_enabled())
      {
        gchar *thread_id = g_strdup_printf("%u", td->thread_id);
        machine_log_event(G_LOG_DOMAIN, G_LOG_LEVEL_MESSAGE,
            "MESSAGE", "dump job cancelled",
            "EVENT", "dump_job",
            "PHASE", "dump_data",
            "STATUS", "cancelled",
            "THREAD_ID", thread_id,
            "DB", dbt->database->source_database,
            "TABLE", dbt->table,
            NULL);
        g_free(thread_id);
      }
      else
      {
        g_message("Thread %d: Job has been cancelled", td->thread_id);
      }
      return;
    }
    g_atomic_int_inc(dbt->chunks_completed);
    g_mutex_lock(csi->mutex);
  }

  if (csi->position == 0)
    cs->integer_step.estimated_remaining_steps = 0;
  csi->status = COMPLETED;
  g_mutex_unlock(csi->mutex);
}

void process_integer_chunk(struct table_job *tj, struct chunk_step_item *csi)
{
  process_integer_chunk_item(tj, csi);
  if (csi->position > 0)
    return;
  // The chunks that this job split off and no other thread has taken
  while (tj->own_chunks)
  {
    struct chunk_step_item *own = tj->own_chunks->data;
    tj->own_chunks = g_list_delete_link(tj->own_chunks, tj->own_chunks);
    g_mutex_lock(own->mutex);
    gboolean available = own->status == UNASSIGNED;
    if (available)
      own->status = ASSIGNED;
    g_mutex_unlock(own->mutex);
    if (available && !shutdown_triggered)
      process_integer_chunk_item(tj, own);
  }
}

void update_integer_where_on_gstring(GString *where, gboolean include_null, GString *prefix, gchar *field, gboolean is_unsigned, union type type, gboolean use_cursor)
{
  union type t;
  if (prefix && prefix->len > 0)
  {
    //    g_message("update_integer_where_on_gstring:: Prefix: %s", prefix->str);
    g_string_append_printf(where, "(%s AND ",
        prefix->str);
  }
  if (include_null)
  {
    //    g_message("update_integer_where_on_gstring:: with_null");
    g_string_append_printf(where, "(%s%s%s IS NULL OR", identifier_quote_character_str, field, identifier_quote_character_str);
  }
  g_string_append(where, "(");
  if (is_unsigned)
  {
    t.unsign.min = type.unsign.min;
    if (!use_cursor)
      t.unsign.cursor = type.unsign.max;
    else
      t.unsign.cursor = type.unsign.cursor;
    if (t.unsign.min == t.unsign.cursor)
    {
      g_string_append_printf(where, "%s%s%s = %" G_GUINT64_FORMAT,
          identifier_quote_character_str, field, identifier_quote_character_str, t.unsign.cursor);
    }
    else
    {
      g_string_append_printf(where, "%" G_GUINT64_FORMAT " <= %s%s%s AND %s%s%s <= %" G_GUINT64_FORMAT,
          t.unsign.min,
          identifier_quote_character_str, field, identifier_quote_character_str, identifier_quote_character_str, field, identifier_quote_character_str,
          t.unsign.cursor);
    }
  }
  else
  {
    t.sign.min = type.sign.min;
    if (!use_cursor)
      t.sign.cursor = type.sign.max;
    else
      t.sign.cursor = type.sign.cursor;
    if (t.sign.min == t.sign.cursor)
    {
      g_string_append_printf(where, "%s%s%s = %" G_GINT64_FORMAT,
          identifier_quote_character_str, field, identifier_quote_character_str, t.sign.cursor);
    }
    else
    {
      g_string_append_printf(where, "%" G_GINT64_FORMAT " <= %s%s%s AND %s%s%s <= %" G_GINT64_FORMAT,
          t.sign.min,
          identifier_quote_character_str, field, identifier_quote_character_str, identifier_quote_character_str, field, identifier_quote_character_str,
          t.sign.cursor);
    }
  }
  if (include_null)
    g_string_append(where, ")");
  g_string_append(where, ")");
  if (prefix && prefix->len > 0)
    g_string_append(where, ")");
  //  g_message("update_integer_where_on_gstring:: where = |%s|", where->str);
}

void update_where_on_integer_step(struct chunk_step_item *csi)
{
  struct integer_step *chunk_step = &(csi->chunk_step->integer_step);
  g_string_set_size(csi->where, 0);
  update_integer_where_on_gstring(csi->where, csi->include_null, csi->prefix, csi->field, chunk_step->is_unsigned, chunk_step->type, TRUE);
}

void determine_if_we_can_go_deeper(struct chunk_step_item *csi, guint64 rows)
{
  if (csi->multicolumn && csi->position == 0)
  {
    trace("is_unsigned: %d | rows: %lld | max - min: %lld", csi->chunk_step->integer_step.is_unsigned, rows, csi->chunk_step->integer_step.is_unsigned ? (csi->chunk_step->integer_step.type.unsign.max - csi->chunk_step->integer_step.type.unsign.min) : gint64_abs(csi->chunk_step->integer_step.type.sign.max - csi->chunk_step->integer_step.type.sign.min));

    if (
        // In a multi column table, we will use the first column to split the table.
        // This calculation will let us know how many rows are we getting on average per first column value
        // we need to have have at least 1 chunk size per first column to perform multi column spliting
        (csi->chunk_step->integer_step.is_unsigned && (rows / (csi->chunk_step->integer_step.type.unsign.max - csi->chunk_step->integer_step.type.unsign.min) > 1)) ||
        (!csi->chunk_step->integer_step.is_unsigned && (rows / signed_distance(csi->chunk_step->integer_step.type.sign.min, csi->chunk_step->integer_step.type.sign.max) > 1)))
    {
      csi->chunk_step->integer_step.min_chunk_step_size = 1;
      csi->chunk_step->integer_step.is_step_fixed_length = TRUE;
      csi->chunk_step->integer_step.max_chunk_step_size = 1;
      csi->chunk_step->integer_step.step = 1;
    }
    else
      csi->multicolumn = FALSE;
  }
}
