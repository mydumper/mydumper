#!/bin/bash
#
# --skip-indexes and --skip-constraints with element types and names (#2469).
#
# myloader: the statements it sends are captured by the capture_queries
# LD_PRELOAD library (test/capture_queries) and checked against a model of
# the split of the CREATE TABLE of the dump, the one of before #2469:
# - the secondary indexes are added by one ALTER TABLE after the data (a new
#   one for each FULLTEXT index after the first one, and past
#   --optimize-keys-batchsize), the FOREIGN KEYs by another one at the end,
#   and the rest stays in the CREATE TABLE; an index whose first column is
#   the AUTO_INCREMENT column always stays;
# - what --skip-indexes and --skip-constraints match, by type or by name, is
#   left out.
# The timing is checked on the order of the statements. The restored tables
# must have the rows and, when nothing is skipped, the SHOW CREATE TABLE of
# the source. The values are also given in [myloader] and per table, and the
# warnings and errors checked.
# mydumper: the CREATE TABLE of the dump has every element of the source but
# the ones skipped, and myloader restores it.
#
# Usage: test/test_skip_indexes_constraints.sh <mydumper> <myloader> <libcapture_queries.so>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable or
# lacks CHECK constraints, unless SKIP_FILTER_TEST_REQUIRE_DB=1.
# SKIP_FILTER_TEST_KEEP_WORKDIR=1 keeps the dumps, captures and logs.

set -uo pipefail
export LC_ALL=C

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"
shim_lib="${3:-./libcapture_queries.so}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
if [[ -n "${mysql_password}" ]]; then
  conn_args+=(--password "${mysql_password}")
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --batch --skip-column-names)

src_db="skip_filter_src"
dst_db="skip_filter_dst"
rows=100

for f in "${mydumper_bin}" "${myloader_bin}" "${shim_lib}"; do
  [[ -e "${f}" ]] || { echo "not found: ${f}" >&2; exit 1; }
done
shim_lib="$(cd "$(dirname "${shim_lib}")" && pwd)/$(basename "${shim_lib}")"

skip() {
  echo "Skipping --skip-indexes/--skip-constraints test: $1" >&2
  [[ "${SKIP_FILTER_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

"${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1 || skip "cannot connect to ${mysql_host}:${mysql_port}"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/skip-filter.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${SKIP_FILTER_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

# t_all has every element type; its AUTO_INCREMENT column keeps the PRIMARY
# KEY and k_id_s in the CREATE TABLE. t_pk has a PRIMARY KEY that can be
# deferred.
parent_values="" all_values="" pk_values=""
for ((i = 1; i <= rows; i++)); do
  parent_values+="${parent_values:+,}(${i})"
  all_values+="${all_values:+,}(${i},${i},$(( (i % 50) + 1 )),$(( (i % 10) + 1 )),'title ${i}','body ${i}',POINT(${i},${i}),${i})"
  pk_values+="${pk_values:+,}(${i},${i},$(( i % 7 )))"
done
"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; CREATE DATABASE \`${src_db}\`" ||
  { echo "cannot create ${src_db}" >&2; exit 1; }
create_t_all() {
  "${mysql_cmd[@]}" "${src_db}" -e "CREATE TABLE t_all (id INT NOT NULL AUTO_INCREMENT, u INT, s INT, p INT,
  title VARCHAR(100), body TEXT, g POINT NOT NULL $1, v INT,
  PRIMARY KEY (id), UNIQUE KEY uk_u (u), KEY k_s (s), KEY k_id_s (id, s),
  FULLTEXT KEY ft_title (title), FULLTEXT KEY ft_body (body), SPATIAL KEY sp_g (g),
  CONSTRAINT fk_p FOREIGN KEY (p) REFERENCES parent (id), CONSTRAINT chk_v CHECK (v > 0)) ENGINE=InnoDB" 2>/dev/null
}
"${mysql_cmd[@]}" "${src_db}" -e "CREATE TABLE parent (id INT NOT NULL PRIMARY KEY) ENGINE=InnoDB" ||
  { echo "cannot create the source tables" >&2; exit 1; }
# SRID 0 keeps MySQL 8 from warning that the SPATIAL index is not used
create_t_all "SRID 0" || create_t_all "" || skip "cannot create a table with FULLTEXT and SPATIAL indexes"
"${mysql_cmd[@]}" "${src_db}" <<SQL || { echo "cannot fill the source tables" >&2; exit 1; }
CREATE TABLE t_pk (id INT NOT NULL, a INT, b INT, PRIMARY KEY (id), UNIQUE KEY uk_a (a), KEY k_b (b)) ENGINE=InnoDB;
INSERT INTO parent VALUES ${parent_values};
INSERT INTO t_all VALUES ${all_values};
INSERT INTO t_pk VALUES ${pk_values};
SQL

"${mysql_cmd[@]}" "${src_db}" -e "SHOW CREATE TABLE t_all" | grep -q 'CHECK' ||
  skip "the server does not support CHECK constraints"

tables=(parent t_all t_pk)
# Every run uses its own defaults file: the default one may change the split
empty_cnf="${workdir}/empty.cnf"
printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${empty_cnf}"

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }

dump="${workdir}/dump"
if ! "${mydumper_bin}" --defaults-file="${empty_cnf}" "${conn_args[@]}" -B "${src_db}" -o "${dump}" \
    --sync-thread-lock-mode NO_LOCK -t 2 -v 3 >"${workdir}/mydumper.log" 2>&1; then
  echo "mydumper failed:" >&2
  grep -E 'CRITICAL|ERROR' "${workdir}/mydumper.log" | tail -3 >&2
  exit 1
fi

# The elements of a statement, one per line as TYPE:name, in order. The
# statement is a CREATE TABLE of the dump (newlines) or a captured one (\n).
elements() {
  sed -e 's/\\n/\n/g' | sed -nE \
    -e 's/^( ADD)?  PRIMARY KEY .*/PRIMARY:PRIMARY/p' \
    -e 's/^( ADD)?  UNIQUE (KEY|INDEX) `([^`]+)`.*/UNIQUE:\3/p' \
    -e 's/^( ADD)?  (KEY|INDEX) `([^`]+)`.*/SECONDARY:\3/p' \
    -e 's/^( ADD)?  FULLTEXT (KEY|INDEX) `([^`]+)`.*/FULLTEXT:\3/p' \
    -e 's/^( ADD)?  SPATIAL (KEY|INDEX) `([^`]+)`.*/SPATIAL:\3/p' \
    -e 's/^( ADD)?  CONSTRAINT `([^`]+)` FOREIGN KEY.*/FOREIGN:\2/p' \
    -e 's/^( ADD)?  CONSTRAINT `([^`]+)` CHECK.*/CHECK:\2/p'
}

# model <table> <groups> <skipped> <batchsize>: the expected split of the
# CREATE TABLE of <table>, as lines
#   CREATE <sorted elements that stay in the CREATE TABLE>
#   ALTER <group> <elements of one ALTER TABLE, in order>
# <groups> is UNIQUE+SECONDARY+FULLTEXT+SPATIAL,FOREIGN (the split of
# myloader), FOREIGN or empty. <skipped> is a comma separated list of types
# and of names in backticks, I`name` of an index or C`name` of a constraint.
model() {
  local table=$1 groups=$2 skipped=$3 batch=$4
  local schema="${dump}/${src_db}.${table}-schema.sql"
  local autoinc
  autoinc=$(grep -E '^  `[^`]+` .*AUTO_INCREMENT' "${schema}" | sed -E 's/^  (`[^`]+`).*/(\1/')
  sed -n '/^CREATE TABLE/,/^)/p' "${schema}" | while IFS= read -r line; do
    e=$(elements <<<"${line}")
    [[ -z "${e}" ]] && continue
    # An index whose first column is the AUTO_INCREMENT column stays
    local inline=0
    case "${e%%:*}" in
      PRIMARY | UNIQUE | SECONDARY | FULLTEXT | SPATIAL)
        [[ -n "${autoinc}" && "${line}" == *"${autoinc}"* ]] && inline=1 ;;
    esac
    echo "${inline} ${e}"
  done | awk -v groups="${groups}" -v skipped="${skipped}" -v batch="${batch}" '
    function emit(k,    n, m, i, out, fulltext, count) {
      if (!(k in members)) return
      n = split(members[k], m, " ")
      out = ""; fulltext = 0; count = 0
      for (i = 1; i <= n; i++) {
        if (m[i] ~ /^FULLTEXT:/) fulltext++
        if (fulltext > 1) { print "ALTER " k out; out = ""; fulltext = 1; count = 1 }
        else if (k != foreign_group && batch > 0 && ++count > batch) { print "ALTER " k out; out = ""; count = 1 }
        out = out " " m[i]
      }
      print "ALTER " k out
    }
    BEGIN {
      ng = split(groups, g, ",")
      for (i = 1; i <= ng; i++) {
        n = split(g[i], t, "+")
        for (j = 1; j <= n; j++) group[t[j]] = i
        if (g[i] ~ /FOREIGN/) foreign_group = i
      }
      n = split(skipped, d, ",")
      for (i = 1; i <= n; i++) {
        if (d[i] ~ /^[IC]`/) { name = d[i]; gsub(/`/, "", name); skip_name[tolower(name)] = 1 }
        else skip_type[d[i]] = 1
      }
    }
    {
      type = $2; sub(/:.*/, "", type)
      name = $2; sub(/^[^:]*:/, "", name)
      if ($1 == 1) { inline[++ni] = $2; next }
      family = (type == "FOREIGN" || type == "CHECK") ? "c" : "i"
      if (type != "PRIMARY" && ((type in skip_type) || (family tolower(name) in skip_name))) next
      if (type in group) { k = group[type]; members[k] = members[k] " " $2 }
      else inline[++ni] = $2
    }
    END {
      line = "CREATE"
      for (i = 1; i <= ni; i++) sorted[i] = inline[i]
      for (i = 1; i <= ni; i++) for (j = i + 1; j <= ni; j++) if (sorted[j] < sorted[i]) { s = sorted[i]; sorted[i] = sorted[j]; sorted[j] = s }
      for (i = 1; i <= ni; i++) line = line " " sorted[i]
      print line
      for (o = 1; o <= ng; o++)
        if (o != foreign_group) emit(o)
      if (foreign_group) emit(foreign_group)
    }'
}

# The split myloader did, from the statements it sent, in the format of model
# (the group of an ALTER TABLE is the one of its first element)
captured() {
  local capture=$1 table=$2 groups=$3
  echo "CREATE$(grep -E "^CREATE TABLE (IF NOT EXISTS )?\`${table}\` " "${capture}" | head -1 | elements | sort |
    sed 's/^/ /' | tr -d '\n')"
  grep -E "^(\\\\n)*ALTER TABLE \`${table}\` " "${capture}" | while IFS= read -r statement; do
    local e first k=0 i=0
    e=$(elements <<<"${statement}" | tr '\n' ' ' | sed 's/ $//')
    first=${e%% *}
    first=${first%%:*}
    IFS=, read -ra gs <<<"${groups}"
    for i in "${!gs[@]}"; do
      [[ "+${gs[$i]}+" == *"+${first}+"* ]] && k=$((i + 1))
    done
    echo "ALTER ${k} ${e}"
  done
}

# show_create <db> <table>: the lines of SHOW CREATE TABLE, sorted and without
# AUTO_INCREMENT= or trailing commas: the order of the indexes depends on the
# order they were added in
show_create() {
  "${mysql_cmd[@]}" --raw "$1" -e "SHOW CREATE TABLE \`$2\`" | cut -f2- |
    sed -E -e 's/ AUTO_INCREMENT=[0-9]+//' -e 's/,$//' | sort
}

# line_numbers <capture> <regex>: the line numbers of the captured statements
line_numbers() { grep -nE "$2" "$1" | cut -d: -f1; }

# show_create <db> <table>: the lines of SHOW CREATE TABLE, sorted and without
# AUTO_INCREMENT= or trailing commas: the order of the indexes depends on the
# order they were added in
show_create() {
  "${mysql_cmd[@]}" --raw "$1" -e "SHOW CREATE TABLE \`$2\`" | cut -f2- |
    sed -E -e 's/ AUTO_INCREMENT=[0-9]+//' -e 's/,$//' | sort
}

# line_numbers <capture> <regex>: the line numbers of the captured statements
line_numbers() { grep -nE "$2" "$1" | cut -d: -f1; }

# load <label> <dump> <log> [myloader options...]: myloader into $dst_db,
# capturing the statements in ${workdir}/<label>.sql
load() {
  local label=$1 from=$2 log=$3; shift 3
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
  CAPTURE_REAL_QUERIES_FILE="${workdir}/${label}.sql" LD_PRELOAD="${shim_lib}" "${myloader_bin}" \
    --defaults-file="${cnf}" "${conn_args[@]}" -d "${from}" -B "${dst_db}" -t 2 -v 3 "$@" >"${log}" 2>&1
}

# check_restored <label> <compare SHOW CREATE TABLE: 0|1>
check_restored() {
  local label=$1 compare=$2 t count src dst
  for t in "${tables[@]}"; do
    count=$("${mysql_cmd[@]}" "${dst_db}" -e "SELECT COUNT(*) FROM \`${t}\`")
    [[ "${count}" == "${rows}" ]] || fail "${label}" "${t} has ${count} rows, expected ${rows}"
    [[ ${compare} -eq 1 ]] || continue
    src=$(show_create "${src_db}" "${t}")
    dst=$(show_create "${dst_db}" "${t}")
    if [[ "${src}" != "${dst}" ]]; then
      fail "${label}" "SHOW CREATE TABLE ${t} differs from the source (sorted lines):"
      diff <(echo "${src}") <(echo "${dst}") | sed 's/^/       /'
    fi
  done
}

# run <label> <groups> <skipped t_all> <skipped t_pk> <batchsize> <timing> [myloader options...]
# <groups> and <skipped> as model says, <timing> PER_TABLE, ALL_TABLES,
# BEFORE_DATA (the indexes right after the CREATE TABLE) or NONE.
run() {
  local label=$1 groups=$2 skipped_all=$3 skipped_pk=$4 batch=$5 timing=$6; shift 6
  local log="${workdir}/myloader_${label}.log" capture="${workdir}/${label}.sql"
  local failures_before=${failures} t
  if ! load "${label}" "${dump}" "${log}" "$@"; then
    fail "${label}" "myloader failed:"
    grep -iE 'error|critical' "${log}" | head -3 | sed 's/^/       /'
    return
  fi
  local last_insert
  last_insert=$(line_numbers "${capture}" '^(/\*[^*]*\*/ )?INSERT INTO ' | tail -1)
  for t in t_all t_pk; do
    local expected got skipped=${skipped_all}
    [[ ${t} == t_pk ]] && skipped=${skipped_pk}
    expected=$(model "${t}" "${groups}" "${skipped}" "${batch}")
    got=$(captured "${capture}" "${t}" "${groups}")
    if [[ "${expected}" != "${got}" ]]; then
      fail "${label}" "split of ${t} differs (expected, got):"
      diff <(echo "${expected}") <(echo "${got}") | sed 's/^/       /'
    fi
    # Timing
    local first_insert table_insert alter_lines line statement last_index_alter=0
    first_insert=$(line_numbers "${capture}" "^(/\\*[^*]*\\*/ )?INSERT INTO \`${t}\`" | head -1)
    table_insert=$(line_numbers "${capture}" "^(/\\*[^*]*\\*/ )?INSERT INTO \`${t}\`" | tail -1)
    alter_lines=$(line_numbers "${capture}" "^(\\\\n)*ALTER TABLE \`${t}\` ")
    for line in ${alter_lines}; do
      statement=$(sed -n "${line}p" "${capture}")
      if [[ "${statement}" == *" FOREIGN KEY "* ]]; then
        [[ ${line} -gt ${last_insert} ]] || fail "${label}" "the FOREIGN KEY of ${t} was added before the end of the data"
        [[ ${line} -gt ${last_index_alter} ]] || fail "${label}" "the FOREIGN KEY of ${t} was added before its indexes"
      else
        last_index_alter=${line}
        case "${timing}" in
          PER_TABLE) [[ ${line} -gt ${table_insert} ]] || fail "${label}" "an ALTER TABLE of ${t} ran before its data" ;;
          ALL_TABLES) [[ ${line} -gt ${last_insert} ]] || fail "${label}" "an ALTER TABLE of ${t} ran before the data of all tables" ;;
          BEFORE_DATA) [[ ${line} -lt ${first_insert} ]] || fail "${label}" "an ALTER TABLE of ${t} ran after its data" ;;
          NONE) fail "${label}" "an ALTER TABLE of ${t} that adds indexes was sent" ;;
        esac
      fi
    done
  done
  local compare=0
  [[ -z "${skipped_all}${skipped_pk}" ]] && compare=1
  check_restored "${label}" ${compare}
  [[ ${failures} -eq ${failures_before} ]] && echo "ok   [${label}]"
}

# expect_log <label> <present: 0|1> <regex>: in the log of the last run
expect_log() {
  if grep -qE "$3" "${workdir}/myloader_$1.log"; then
    [[ $2 -eq 1 ]] || fail "$1" "unexpected in the log: $(grep -E "$3" "${workdir}/myloader_$1.log" | head -1)"
  else
    [[ $2 -eq 0 ]] || fail "$1" "not in the log: $3"
  fi
}

index_groups="UNIQUE+SECONDARY+FULLTEXT+SPATIAL,FOREIGN"
all_indexes="UNIQUE,SECONDARY,FULLTEXT,SPATIAL"
all_constraints="FOREIGN,CHECK"
cnf="${empty_cnf}"

# Before #2469, and still: the default and the options without a value
run default "${index_groups}" "" "" 0 PER_TABLE
run all_tables "${index_groups}" "" "" 0 ALL_TABLES --optimize-keys AFTER_IMPORT_ALL_TABLES
run batchsize "${index_groups}" "" "" 2 PER_TABLE --optimize-keys-batchsize 2
run skip_indexes "${index_groups}" "${all_indexes}" "${all_indexes}" 0 PER_TABLE --skip-indexes
run skip_constraints "${index_groups}" "${all_constraints}" "${all_constraints}" 0 PER_TABLE --skip-constraints
run optimize_keys_skip "" "" "" 0 NONE --optimize-keys SKIP
run optimize_keys_skip_skip_indexes "FOREIGN" "${all_indexes}" "${all_indexes}" 0 NONE --optimize-keys SKIP --skip-indexes
# With SKIP and --skip-constraints the indexes are added right after the CREATE TABLE
run optimize_keys_skip_skip_constraints "${index_groups}" "${all_constraints}" "${all_constraints}" 0 BEFORE_DATA --optimize-keys SKIP --skip-constraints

if [[ "${SKIP_FILTER_TEST_BASELINE_ONLY:-0}" != "1" ]]; then
  # Values: no value before another option, 1, true, 0, false
  run no_value_first "${index_groups}" "${all_indexes}" "${all_indexes}" 0 PER_TABLE --skip-indexes --optimize-keys-batchsize 0
  run value_true "${index_groups}" "${all_indexes},${all_constraints}" "${all_indexes},${all_constraints}" 0 PER_TABLE --skip-indexes=TRUE --skip-constraints=1
  run value_false "${index_groups}" "" "" 0 PER_TABLE --skip-indexes=false --skip-constraints=0
  # Types and names
  run indexes_fulltext "${index_groups}" "FULLTEXT" "FULLTEXT" 0 PER_TABLE --skip-indexes=fulltext
  run mixed "${index_groups}" 'SPATIAL,I`uk_u`,C`chk_v`' 'SPATIAL,I`uk_u`' 2 PER_TABLE \
    '--skip-indexes=SPATIAL,`UK_U`' '--skip-constraints=`chk_v`' --optimize-keys-batchsize 2
  run constraints_foreign "${index_groups}" "FOREIGN" "FOREIGN" 0 ALL_TABLES --skip-constraints=FOREIGN --optimize-keys AFTER_IMPORT_ALL_TABLES
  run constraints_check "${index_groups}" "CHECK" "CHECK" 0 PER_TABLE --skip-constraints=CHECK
  # The index of the FOREIGN KEY: skipped, with a warning
  run foreign_key_index "${index_groups}" 'I`fk_p`' "" 0 PER_TABLE '--skip-indexes=`fk_p`'
  expect_log foreign_key_index 1 'Skipped index `fk_p` of t_all backs the FOREIGN KEY `fk_p`'
  # The index on the AUTO_INCREMENT column: kept, with a warning
  run autoinc_index "${index_groups}" "" "" 0 PER_TABLE '--skip-indexes=`k_id_s`'
  expect_log autoinc_index 1 'Index `k_id_s` of t_all is not skipped'
  # A global name that a table does not have: no warning
  expect_log autoinc_index 0 'there is no index'
  # SKIP and a list: the indexes that are left right after the CREATE TABLE
  run optimize_keys_skip_fulltext "${index_groups}" "FULLTEXT" "FULLTEXT" 0 BEFORE_DATA --optimize-keys=SKIP --skip-indexes=FULLTEXT

  # The config file: [myloader]
  cnf="${workdir}/myloader.cnf"
  printf '[myloader]\nskip-indexes=0\nskip-constraints=1\n' >"${cnf}"
  run config_values "${index_groups}" "${all_constraints}" "${all_constraints}" 0 PER_TABLE
  printf '[myloader]\nskip-indexes=FULLTEXT,`uk_u`\n' >"${cnf}"
  run config_list "${index_groups}" 'FULLTEXT,I`uk_u`' 'FULLTEXT,I`uk_u`' 0 PER_TABLE
  # The command line goes before [myloader]
  run config_command_line "${index_groups}" "SPATIAL" "SPATIAL" 0 PER_TABLE --skip-indexes=SPATIAL
  # Per table, over the global option, with a name that matches nothing
  printf '[myloader]\nskip-indexes=1\n[`%s`.`t_all`]\nskip-indexes=`k_s`,`k_typo`\n[`%s`.`t_pk`]\nskip-indexes=0\n' "${src_db}" "${src_db}" >"${cnf}"
  run config_per_table "${index_groups}" 'I`k_s`' "" 0 PER_TABLE
  expect_log config_per_table 1 'skip-indexes of `'"${src_db}"'`.`t_all`: there is no index `k_typo`'
  expect_log config_per_table 0 'there is no index `k_s`'
  # A wildcard section: no warning for the tables that lack a name
  printf '[`%s`.``]\nskip-constraints=`chk_v`\n' "${src_db}" >"${cnf}"
  run config_wildcard "${index_groups}" 'C`chk_v`' "" 0 PER_TABLE
  expect_log config_wildcard 0 'there is no constraint'
  printf '[`%s`.`t_pk`]\nskip-constraints=`chk_v`\n' "${src_db}" >"${cnf}"
  run config_table_typo "${index_groups}" "" "" 0 PER_TABLE
  expect_log config_table_typo 1 'skip-constraints of `'"${src_db}"'`.`t_pk`: there is no constraint `chk_v`'
  cnf="${empty_cnf}"

  # Errors
  bad_cnf="${workdir}/bad.cnf"
  : >"${bad_cnf}"
  for args in "--skip-indexes=PRIMARY" "--skip-indexes=FOREIGN" "--skip-constraints=UNIQUE" "--skip-indexes=BOGUS" \
      '--skip-indexes=`k_s' "--skip-indexes=k_s" "--skip-constraints=CHECK,,FOREIGN"; do
    if "${myloader_bin}" --defaults-file="${bad_cnf}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" "${args}" >"${workdir}/bad.log" 2>&1; then
      fail "bad_value" "${args} was accepted"
    elif ! grep -qE -- "--skip-(indexes|constraints): " "${workdir}/bad.log"; then
      fail "bad_value" "${args}: the error does not name the option: $(tail -1 "${workdir}/bad.log")"
    fi
    if "${mydumper_bin}" --defaults-file="${bad_cnf}" "${conn_args[@]}" -B "${src_db}" -o "${workdir}/bad_dump" "${args}" >"${workdir}/bad.log" 2>&1; then
      fail "bad_value" "mydumper ${args} was accepted"
    fi
  done
  printf '[`%s`.`t_all`]\nskip-indexes=PRIMARY\n' "${src_db}" >"${bad_cnf}"
  if "${myloader_bin}" --defaults-file="${bad_cnf}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" >"${workdir}/bad.log" 2>&1 ||
      ! grep -q 'skip-indexes in \[`'"${src_db}"'`.`t_all`\]: the PRIMARY KEY can not be skipped' "${workdir}/bad.log"; then
    fail "bad_value" "skip-indexes=PRIMARY in a table section: $(tail -1 "${workdir}/bad.log")"
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
  [[ ${failures} -eq 0 ]] && echo "ok   [bad_values]"

  # mydumper: what is skipped is removed from the CREATE TABLE, the rest
  # stays in it, and myloader restores the dump
  # mydumper_run <label> <skipped t_all> <skipped t_pk> [mydumper options...]
  mydumper_run() {
    local label=$1 skipped_all=$2 skipped_pk=$3 failures_before=${failures} t; shift 3
    local out="${workdir}/dump_${label}"
    if ! "${mydumper_bin}" --defaults-file="${empty_cnf}" "${conn_args[@]}" -B "${src_db}" -o "${out}" \
        --sync-thread-lock-mode NO_LOCK -t 2 -v 3 "$@" >"${workdir}/mydumper_${label}.log" 2>&1; then
      fail "${label}" "mydumper failed: $(grep -E 'CRITICAL|ERROR' "${workdir}/mydumper_${label}.log" | head -1)"
      return
    fi
    for t in t_all t_pk; do
      local skipped=${skipped_all} expected got
      [[ ${t} == t_pk ]] && skipped=${skipped_pk}
      # Every element in the CREATE TABLE: no group moves any
      expected=$(model "${t}" "" "${skipped}" 0)
      got="CREATE$(sed -n '/^CREATE TABLE/,/^)/p' "${out}/${src_db}.${t}-schema.sql" | elements | sort | sed 's/^/ /' | tr -d '\n')"
      [[ "${expected}" == "${got}" ]] || fail "${label}" "CREATE TABLE of ${t}: expected '${expected}', got '${got}'"
      grep -q '^ALTER TABLE' "${out}/${src_db}.${t}-schema.sql" && fail "${label}" "the schema file of ${t} has an ALTER TABLE"
    done
    if ! load "${label}" "${out}" "${workdir}/myloader_${label}.log"; then
      fail "${label}" "myloader failed on the dump: $(grep -iE 'critical' "${workdir}/myloader_${label}.log" | head -1 | cut -c1-200)"
    else
      check_restored "${label}" 0
    fi
    [[ ${failures} -eq ${failures_before} ]] && echo "ok   [${label}]"
  }
  mydumper_run mydumper_skip_indexes "${all_indexes}" "${all_indexes}" --skip-indexes
  mydumper_run mydumper_skip_constraints "${all_constraints}" "${all_constraints}" --skip-constraints
  mydumper_run mydumper_mixed 'FULLTEXT,I`uk_u`,C`chk_v`' 'FULLTEXT,I`uk_u`' --skip-indexes='fulltext,`uk_u`' '--skip-constraints=`chk_v`'
  mydumper_run mydumper_foreign "FOREIGN" "FOREIGN" --skip-constraints=FOREIGN
  if ! grep -q 'Skipped index `fk_p` of t_all backs the FOREIGN KEY' "${workdir}/mydumper_mydumper_mixed.log"; then
    mydumper_run mydumper_fk_index 'I`fk_p`' "" '--skip-indexes=`fk_p`'
    grep -q 'Skipped index `fk_p` of t_all backs the FOREIGN KEY `fk_p`' "${workdir}/mydumper_mydumper_fk_index.log" ||
      fail mydumper_fk_index "no warning about the index of the FOREIGN KEY"
  fi
fi

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "--skip-indexes and --skip-constraints skip what they list"
