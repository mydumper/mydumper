#!/bin/bash
mydumper_log="/tmp/test_mydumper.log"
tmp_mydumper_log="/tmp/test_mydumper.log.tmp"
myloader_log="/tmp/test_myloader.log"
tmp_myloader_log="/tmp/test_myloader.log.tmp"
mydumper_stor_dir="/tmp/data"
mysqldumplog=/tmp/mysqldump.sql
retries=1
directories="specific"
export mysql_user=root

die()
{
    [ -n "$1" ] && echo "$1" >&2;
    exit 1
}

finish()
{
  echo "Test finished successfully!"
  exit 0
}

if [ -x ./mydumper -a -x ./myloader ]
then
  mydumper="./mydumper"
  myloader="./myloader"
else
  mydumper=`which mydumper` ||
    die "mydumper not found!"
  myloader=`which myloader` ||
    die "myloader not found!"
fi

mysqldump_exe=`which mariadb-dump` ||
mysqldump_exe=`which mysqldump` ||
  die "mysqldump client not found!"
# MySQL's mysqldump queries information_schema.COLUMN_STATISTICS on servers
# reporting version >= 8.0, which includes MariaDB >= 11.0 that has no such
# table: the dump then fails. mariadb-dump does not know the option.
mysqldump_extra_args=""
if $mysqldump_exe --help 2>/dev/null | grep -q -- '--column-statistics'
then
  mysqldump_extra_args="--column-statistics=0"
fi

mysql_exe=`which mariadb` ||
mysql_exe=`which mysql` ||
  die "mysql client not found!"
export mysql_exe=${mysql_exe}

# The MySQL 9.7 and Innovation clients do not process client commands, like
# source, in batch mode unless --commands is given. mariadb does not know it.
mysql_extra_args=""
if $mysql_exe --help 2>/dev/null | grep -q -- '--commands'
then
  mysql_extra_args="--commands"
fi
export mysql_extra_args

if [ -z "$MYSQLX_UNIX_PORT" -a -z "$MYSQL_UNIX_PORT" ]
then
  for d in /var/lib/mysql /var/run /tmp
  do
    if [ -S $d/mysqlx.sock ]; then
      export MYSQLX_UNIX_PORT=$d/mysqlx.sock
      echo "X socket: $MYSQLX_UNIX_PORT"
    fi
    if [ -S $d/mysql.sock ]; then
      export MYSQL_UNIX_PORT=$d/mysql.sock
      echo "Socket: $MYSQL_UNIX_PORT"
      break
    elif [ -S $d/mysqld.sock ]; then
      export MYSQL_UNIX_PORT=$d/mysqld.sock
      echo "Socket: $MYSQL_UNIX_PORT"
      break
    fi
  done
fi

if [ -z "$MYSQLX_UNIX_PORT" -a -z "$MYSQL_UNIX_PORT" ]
then
  if [ -z "${MYSQL_HOST}" ];
  then
    export MYSQL_HOST=127.0.0.1
  fi
  if [ -z "${MYSQL_TCP_PORT}" ];
  then
    export MYSQL_TCP_PORT=3306
  fi
  echo "Using TCP connection to $MYSQL_HOST:$MYSQL_TCP_PORT"
fi

mysqldump()
{
  # mysqldump doesn't respect $MYSQL_HOST
  local host_arg=${MYSQL_HOST:+-h $MYSQL_HOST}
  # No locks: --skip-lock-tables avoids LOCK TABLES while dumping (enabled by
  # --opt), --skip-add-locks keeps LOCK/UNLOCK TABLES out of the dump file.
  $mysqldump_exe --no-defaults $host_arg -f --skip-lock-tables --skip-add-locks $mysqldump_extra_args --user $mysql_user "$@" || exit
}
export -f mysqldump

mysql()
{
  # mysql seems to respect $MYSQL_HOST
  $mysql_exe --no-defaults $mysql_extra_args -f --user $mysql_user "$@" || exit
}
export -f mysql

# LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so
# export LD_PRELOAD
export G_DEBUG=fatal-criticals
> $mydumper_log
> $myloader_log

optstring_long="case:,rr-myloader,rr-mydumper,debug,skip-dynamic,skip-backup,prepare,directories:,retry:,replica-host:,replica-port:,source-db:,target-db:,encrypt-tables"
optstring_short="c:,e:LDd"

opts=$(getopt -o "${optstring_short}" --long "${optstring_long}" --name "$0" -- "$@") ||
    exit $?
eval set -- "$opts"

unset skip_dynamic
unset skip_backup
unset prepare_only
unset case_num
unset case_repeat
unset rr_myloader
unset rr_mydumper
unset case_min
unset case_max
unset replica_host
unset replica_port
unset source_db
unset target_db
unset encrypt_tables
log_level="--verbose 4"

while true
do
  case "$1" in
  -c|--case)
    if [[ "$2" == *:* ]]
    then
      case_repeat=${2##*:}
      [[ case_repeat -lt 1 ]] &&
        case_repeat=$(printf "%u/2\n" -2 | bc) # infinity (almost)
    fi
    case_num=${2%%:*}
    case_num=${case_num###}
    echo "Executing test case: #${case_num}${case_repeat:+ for $case_repeat times}  "
    case_repeat=${case_repeat:-1}
    shift 2;;
  -e)
    if [[ "$2" == *:* ]]
    then
      case_max=${2##*:}
      [[ case_max -lt 1 ]] &&
        case_max=$(printf "%u/2\n" -2 | bc)
    fi
    case_min=${2%%:*}
    case_min=${case_min###}

    if (( ${case_max} < ${case_min} ))
    then
      echo "Error setting the max case (${case_max}) and the starting case (${case_min})"
      exit
    fi
    echo "Executing test case: #${case_min} up to case ${case_max}"
    shift 2;;
  -L|--rr-myloader)
    myloader="rr record $myloader"
    shift;;
  -D|--rr-mydumper)
    mydumper="rr record $mydumper"
    shift;;
  -d|--debug)
    log_level="--debug"
    shift;;
  -r|--retry)
    retries=$2
    shift 2;;
  --directories)
    directories=$2
    shift 2;;
  --skip-dynamic)
    skip_dynamic=1
    shift;;
  --skip-backup)
    skip_backup=1
    shift;;
  --prepare)
    prepare_only=1
    shift;;
  --replica-host)
    replica_host=$2
    shift 2;;
  --replica-port)
    replica_port=$2
    shift 2;;
  --source-db)
    source_db=$2
    shift 2;;
  --target-db)
    target_db=$2
    shift 2;;
  --encrypt-tables)
    encrypt_tables=1
    shift;;
  --) shift; break;;
  esac
done

# The replica defaults to the primary connection: host and port when the
# primary uses TCP, or the same socket when it does not.
export replica_host=${replica_host:-$MYSQL_HOST}
export replica_port=${replica_port:-$MYSQL_TCP_PORT}
if [ -n "$replica_port" ] && [ -z "$replica_host" ]
then
  # A port alone would be ignored by the client when it uses the socket
  replica_host=127.0.0.1
fi
if [ -n "$replica_host" ]
then
  echo "Using replica TCP connection to $replica_host:${replica_port:-3306}"
  myloader_global_parameters=" --host=${replica_host} --port=${replica_port}"
else
  echo "Using replica on the same socket as the primary"
fi

# --source-db/--target-db (vendor:version, e.g. percona:5.7 mariadb:10.6):
# the backup is adapted with test/adapt_backup_to_target.sh before importing
if [ -n "$source_db" ] || [ -n "$target_db" ]
then
  if [ -z "$source_db" ] || [ -z "$target_db" ]
  then
    die "--source-db and --target-db must be used together"
  fi
  echo "Migration test from $source_db to $target_db"
fi
adapt_backup_script="$(dirname "$0")/test/adapt_backup_to_target.sh"

mysql_replica()
{
  local host_arg=${replica_host:+-h $replica_host --protocol=TCP}
  local port_arg=${replica_port:+-P $replica_port}
  $mysql_exe --no-defaults $mysql_extra_args -f --user $mysql_user $host_arg $port_arg "$@" || exit
}
export -f mysql_replica

mkdir -p ${mydumper_stor_dir}
rm -rf ${mydumper_stor_dir}


for i in $*
do
  if [ "$($mydumper --version | grep "$i" | wc -l)" != "1" ]
  then
    exit 1
  fi
  if [ "$($myloader --version | grep "$i" | wc -l)" != "1" ]
  then
    exit 1
  fi
done

if [ -x /usr/bin/time ]
then
  declare -a time2=(/usr/bin/time -f 'real: %e; usr: %U; sys: %S; data: %D; faults: %F; rfaults: %R; fsi: %I; fso: %O; socki: %r; socko: %s; mem: %K; rss_avg: %t; rss_max: %M; shared: %X; stack: %p; cpu: %P; swaps: %W; ctx0: %c; ctx1: %w; sigs: %k; ret: %x')
else
  declare -a time2=(time -p)
fi

ulimit -c unlimited
core_pattern=$(cat /proc/sys/kernel/core_pattern)
echo "Core pattern: $core_pattern"
echo "Core limit: $(ulimit -c)"

print_core()
{
  [[ -n "$(which gdb 2> /dev/null)" && "$core_pattern" =~ ^core ]] ||
    return

  local core=$(find . -name "core*" -print -quit)
  if [ -n "$core" ]
  then
    gdb -q --batch -c $core $mydumper -ex "set print frame-arguments all" -ex "bt full"
    rm -f "$core"
  fi
}

backtrace ()
{
   echo "Backtrace is:"
   local i=0
   while caller $i
   do
      i=$((i+1))
   done
}

# --encrypt-tables: encrypts at rest every InnoDB table of a database. The
# server needs a keyring (MySQL/Percona) or a key management plugin (MariaDB).
# It fails when a table is still not encrypted, as mysql() ignores errors.
encrypt_database(){
  local db=$1 option encrypted
  if mysql -N -e "SELECT VERSION()" | grep -qi mariadb
  then
    option="ENCRYPTED=YES"
    encrypted="%ENCRYPTED%=%YES%"
  else
    option="ENCRYPTION='Y'"
    encrypted="%ENCRYPTION%=%Y%"
  fi
  local tables="FROM information_schema.TABLES WHERE TABLE_SCHEMA='${db}' AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB'"
  echo "Encrypting the InnoDB tables of ${db} with ${option}"
  mysql -N -e "SELECT CONCAT('ALTER TABLE \`', TABLE_SCHEMA, '\`.\`', TABLE_NAME, '\` ', \"${option}\", ';') ${tables}" | mysql
  local not_encrypted
  not_encrypted=$(mysql -N -e "SELECT GROUP_CONCAT(TABLE_NAME) ${tables} AND CREATE_OPTIONS NOT LIKE \"${encrypted}\"")
  if [ -n "${not_encrypted}" ] && [ "${not_encrypted}" != "NULL" ]
  then
    die "Tables not encrypted in ${db}: ${not_encrypted}"
  fi
}

prepare_database_in_directory(){
  prepare_database="test/${1}.sql"
  if [ -f ${prepare_database} ]
  then
    mysql < ${prepare_database}
    if [ -n "$encrypt_tables" ] && grep -q "sakila-schema.sql" ${prepare_database}
    then
      encrypt_database sakila
    fi
  fi
}

test_case_dir (){

  echo "Case #${number}${case_cycle:+:$case_cycle}"
  DIR=$1
  mydumper_default_extra_file="${DIR}/mydumper.cnf"
  myloader_default_extra_file="${DIR}/myloader.cnf"

  mydumper_prepare_database="${DIR}/prepare_mydumper.sql"
  mydumper_check="${DIR}/check_mydumper.sh"
  myloader_prepare_database="${DIR}/prepare_myloader.sql"
  myloader_check="${DIR}/check_myloader.sh"
  myloader_pre_execution="${DIR}/pre_myloader.sh"
  myloader_clean_database="${DIR}/clean_databases.sql"

  mydumper_parameters="$log_level --logfile $tmp_mydumper_log --user $mysql_user --checksum-all --defaults-extra-file=${mydumper_default_extra_file}"
  myloader_parameters="$log_level --logfile $tmp_myloader_log --user $mysql_user --checksum-all --checksum=fail --defaults-extra-file=${myloader_default_extra_file} ${myloader_global_parameters}"

  mydumper_execute=0;
  if [ -f $mydumper_default_extra_file ]
  then
    mydumper_stream=$(grep 'stream=' $mydumper_default_extra_file | wc -l )
    mydumper_execute=$(grep '[mydumper]' $mydumper_default_extra_file | wc -l )
  fi
  myloader_execute=0
  if [ -f $myloader_default_extra_file ]
  then
    myloader_execute=$(grep '[myloader]' $myloader_default_extra_file | wc -l )
    myloader_stream=$(grep 'stream=' $myloader_default_extra_file | wc -l )
  fi

  iter=1
  error=0


  if [ -f $mydumper_prepare_database ]
  then
    mysql < $mydumper_prepare_database
  else
    prepare_database_in_directory ${DIR}
  fi

  if (( ${mydumper_execute} > 0 ))
  then
    while (( $iter <= $retries )) && (( $error == 0 ))
    do
      
      # Prepare
      rm -rf ${mydumper_stor_dir}
      # Export
      echo "Exporting database: ${mydumper_parameters}"
      if (( $mydumper_stream >= 1 ))
      then
        "${time2[@]}" $mydumper ${mydumper_parameters} > /tmp/stream.sql
      else
        "${time2[@]}" $mydumper ${mydumper_parameters}
      fi
      error=$?
      cat $tmp_mydumper_log >> $mydumper_log

      if [ -f $mydumper_check ]
      then
        "$mydumper_check" $error
        error=$?
      fi


      if (( $error > 0 ))
      then
        print_core
      fi
      iter=$(( $iter + 1 ))
    done
    if (( $error > 0 )) # && (( $iter > $retries ))
    then
      if [[ ! -n "$skip_backup"  ]]; then
        dump_all_databases
      fi
      echo "Error running: $mydumper ${mydumper_parameters}"
      #cat $tmp_mydumper_log
      mv $tmp_mydumper_log $mydumper_stor_dir
      backtrace
      cat $mydumper_default_extra_file
      cat $myloader_default_extra_file
      exit $error
    fi
    if [ -n "$source_db" ]
    then
      if (( $mydumper_stream >= 1 ))
      then
        echo "Streaming backup: not adapted from $source_db to $target_db"
      elif ! "$adapt_backup_script" "$source_db" "$target_db" "$mydumper_stor_dir"
      then
        echo "Error adapting the backup from $source_db to $target_db"
        backtrace
        exit 1
      fi
    fi
  fi
  if [ -f $myloader_clean_database ]
  then
    mysql_replica < $myloader_clean_database
  else
    mysql_replica < test/clean_databases.sql
  fi
  if [ -f $myloader_prepare_database ]
  then
    mysql_replica < $myloader_prepare_database
  else
    prepare_database_in_directory ${DIR}
  fi
  if [ -f $myloader_pre_execution ]
  then
    "$myloader_pre_execution"
  fi

  if (( ${myloader_execute} > 0 ))
  then
    iter=1
    while (( $iter <= $retries )) && (( $error == 0 ))
    do
      # Import
      echo "Importing database: ${myloader_parameters}"
      if [[ ! -n "$skip_backup"  ]]; then
        dump_all_databases
      fi
      if (( $myloader_stream >= 1 ))
      then
        "${time2[@]}" $myloader ${myloader_parameters} < /tmp/stream.sql
      else
        "${time2[@]}" $myloader ${myloader_parameters} 
      fi
      error=$?
      cat $tmp_myloader_log >> $myloader_log
      if (( $error > 0 ))
      then
        print_core
      fi
      if (( $myloader_stream >= 1 ))
      then
        if [ -d "/tmp/data" ]
        then
          echo "Files found on streaming backup dir"
          error=1
        fi
      fi

      if [ -f $myloader_check ]
      then
        "$myloader_check" $error
        error=$?
      fi


      iter=$(( $iter + 1 ))
    done
    if (( $error > 0 )) # && (( $iter > $retries ))
    then
      mkdir -p $mydumper_stor_dir
      if [[ ! -n "$skip_backup"  ]]; then
        mv $mysqldumplog $mydumper_stor_dir
      fi
      echo "=== specific_26 dump files ==="
      find /tmp/data -maxdepth 1 -type f -name '*specific_26*' -ls

      echo "=== myloader log ==="
      cat "$tmp_myloader_log"
      echo "Error running: $myloader ${myloader_parameters}"
      echo "Error running myloader with mydumper: $mydumper ${mydumper_parameters}"
#      cat $tmp_mydumper_log
#      cat $tmp_myloader_log
      mv $tmp_mydumper_log $mydumper_stor_dir
      mv $tmp_myloader_log $mydumper_stor_dir
      backtrace
      cat $mydumper_default_extra_file
      cat $myloader_default_extra_file
      exit $error
    fi
  fi
}

do_case()
{
  
  if [[ -n "$case_min"  ]]
  then
    number=$( echo "$2" | cut -d'_' -f2 )
    if (( $number >= $case_min  )) && (( $number <= $case_max ))
    then
        "$@" || exit
    fi
    return
  fi
  echo "do case $@"
  if [[ -n "$case_num"  ]]
  then
    number=$( echo "$2" | cut -d'_' -f2 )
    if [[ "$case_num" -ne $number ]]
    then
      return
    fi
    case_cycle=0
    while ((case_cycle++ < case_repeat))
    do
      "$@" || exit
    done
    finish
  fi
  unset case_cycle

  "$@"
}

number=0

prepare_full_test()
{
  if [ ! -f "sakila-db.tar.gz" ]; then
    wget -O sakila-db.tar.gz https://midenok-forks.github.io/sakila-db.tar.gz ||
      exit
  fi
  tar xzf sakila-db.tar.gz
  sed -i 's/last_update TIMESTAMP/last_update TIMESTAMP NOT NULL/g;s/NOT NULL NOT NULL/NOT NULL/g' sakila-db/sakila-schema.sql

  if [ -n "$source_is_tidb" ]
  then
    # TiDB has no spatial types: address.location keeps its WKB bytes in a
    # LONGBLOB, so address and the tables referencing it can be created
    sed -i -e 's#/\*!50705 location GEOMETRY \*/ /\*!80003 SRID 0 \*/#/*!50705 location LONGBLOB */#' \
           -e '/SPATIAL KEY `idx_location`/d' sakila-db/sakila-schema.sql
  fi
}

# TiDB: mydumper reads every table at a tidb_snapshot, which TiDB validates
# against the GC safe point. The standalone server used in CI (unistore, no
# PD) has no GC worker, so the safe point is never written and setting the
# snapshot fails with "can not get 'tikv_gc_safe_point'". Write one far in
# the past when it is missing; real clusters already have it.
prepare_tidb_source()
{
  mysql -e "INSERT IGNORE INTO mysql.tidb VALUES ('tikv_gc_safe_point', '20000101-00:00:00.000 +0000', 'test_mydumper.sh: standalone TiDB has no GC worker')"
  # TiDB creates an empty database named test. It would be restored into
  # every target and then dumped again when that target is a source.
  if [ "$(mysql -N -e "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='test'")" = 0 ]
  then
    mysql -e "DROP DATABASE IF EXISTS test"
  fi
}

if mysql -N -e "SELECT VERSION()" | grep -qi tidb
then
  source_is_tidb=1
  prepare_tidb_source
fi

# Debug copy of the source kept with a failed test. On TiDB, METRICS_SCHEMA
# tables are read from Prometheus/PD (absent in CI) and fail the dump.
dump_all_databases()
{
  if [ -n "$source_is_tidb" ]
  then
    mysqldump --databases $(mysql -N -e "SHOW DATABASES" |
      grep -viE '^(metrics_schema|information_schema|performance_schema)$') > $mysqldumplog
  else
    mysqldump --all-databases > $mysqldumplog
  fi
}

full_test_global(){

  for t in $directories 
  do
    mysql < test/clean_databases.sql
    prepare_database_in_directory ${t}

    local_case_max=$(find test -maxdepth 1 -mindepth 1 -name "${t}_*" -type d | sort -t '_' -k 2 -n | cut -d'_' -f2 | sort -n | tail -1)
    local_case_min=$(find test -maxdepth 1 -mindepth 1 -name "${t}_*" -type d | sort -t '_' -k 2 -n | cut -d'_' -f2 | sort -r -n | tail -1)

    if [ -n "$case_max" ] && (( $case_max < $local_case_max ))
    then
      local_case_max=$case_max
    fi

    if [ -n "$case_min" ] && (( $case_min > $local_case_min ))
    then
      local_case_min=$case_min
    fi
    egrep_text=$( echo $(find test -maxdepth 1 -mindepth 1 -name "${t}_*" -type d | sort -t '_' -k 2 -n | cut -d'_' -f2 | sort -n | awk '{print "_"$1"$"}') | sed 's/ /|/g' )

    for dir in $(find test -maxdepth 1 -mindepth 1 -name "${t}_*" -type d | sort -t '_' -k 2 -n | egrep ${egrep_text})
    do
      echo "Executing test: $dir"
      do_case test_case_dir ${dir}
    done
  done
}


full_dynamic_tests(){
i=1

# mydumper
mysql < test/clean_databases.sql
prepare_database_in_directory dynamic

for compress in "" "compress=GZIP" "compress=ZSTD";
do
  for format in "" "format=CSV" "format=LOAD_DATA"
  do
    for rows in "" "rows=1000" "rows=10:100:10000"
    do
      for file in "" "chunk-filesize=10"
      do
        for extra in "" "statement-size=2000000" "use-savepoints=1"
        do
# myloader
          for keys in "" "optimize-keys=AFTER_IMPORT_ALL_TABLES" "optimize-keys=AFTER_IMPORT_PER_TABLE"
          do
# Both
            for type in "" "stream=1"
            do
              dir=dynamic_${i}
              mkdir -p $dir
              dynamic_mydumper=${dir}/mydumper.cnf
              echo "[mydumper]" > ${dynamic_mydumper}
              if [ "$compress" != "" ]
              then
                echo $compress >> ${dynamic_mydumper}
              fi
              if [ "$format" != "" ]
              then
                echo $format >> ${dynamic_mydumper}
              fi
              if [ "$rows" != "" ]
              then
                echo $rows >> ${dynamic_mydumper}
              fi
              if [ "$file" != "" ]
              then
                echo $file >> ${dynamic_mydumper}
              fi
              if [ "$extra" != "" ]
              then
                echo $extra >> ${dynamic_mydumper}
              fi
              if [ "$type" != "" ]
              then
                echo $type >> ${dynamic_mydumper}
              fi
              echo "routines=1
events=1
triggers=1
outputdir=/tmp/data
regex=^(?!(mysql|sys)(\.|$))" >> ${dynamic_mydumper}
              dynamic_myloader=${dir}/myloader.cnf
              echo "[myloader]
drop-table
max-threads-for-index-creation=1
max-threads-for-post-actions=1
fifodir=/tmp/fifodir
directory=/tmp/data
max-threads-for-schema-creation=1" > ${dynamic_myloader}
              if [ "$keys" != "" ]
              then
                echo $keys >> ${dynamic_myloader}
              fi

              if [ "$type" != "" ]
              then
                echo $type >> ${dynamic_myloader}
                echo "rm -rf /tmp/data" > ${dir}/pre_myloader.sh
                chmod u+x ${dir}/pre_myloader.sh
              fi

              if [ "$format" != "" ]
              then
                echo "[myloader_global_variables]
local_infile=ON" >> ${dynamic_myloader}
              fi

              echo "Executing test: $dir"
              do_case test_case_dir ${dir}


                if [[ ! -n "$case_min"  ]]
                then
              if [ "$type" == "" ]
              then
                if [ -d "/tmp/data" ] && (( $(ls /tmp/data | wc -l ) < 10 ))
                then
                  echo "The amount of files in backup dir is less than 10"
                  exit 1
                fi
              fi
                fi

              rm -rf ${dir}
              i=$(( $i + 1))
            done
          done
        done
      done
    done
  done
done

}

prepare_full_test

if [[ -n "$prepare_only"  ]]; then
  for dir in dynamic
  do
    prepare_database_in_directory ${dir}
  done

  exit
fi

if [[ ! -n "$skip_dynamic"  ]]; then
  full_dynamic_tests
fi

full_test_global &&
  finish

#cat $mydumper_log
#cat $myloader_log
