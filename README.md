# Ripe Database Parser

This utils download and process the ARIN/APNIC/LACNIC/AfriNIC/RIPE databases.

Features:

1. Downloading files
2. Processing files and outputting to CSV
3. Loading data into DuckDB
4. YAML configuration support for customizing data sources

## Prerequisites

- Bun (https://bun.sh)
- DuckDB (https://duckdb.org)

No external dependencies required - uses Bun's built-in features.

```sh
(main)> bun -v
1.2.21

(main)> duckdb -version
v1.3.1 (Ossivalis) 2063dda3e6
```

## Usage

```sh
(main)> bun build ./ripe-tools.ts --compile --outfile ripe-tools

(main)> ./ripe-tools --download | duckdb -c ".read load.sql" ripe.duckdb
...
🎉 Processing completed: 6 files processed, 0 errors

(main)> duckdb -c "select count(*) from inetdata" ripe.duckdb
┌────────────────┐
│  count_star()  │
│     int64      │
├────────────────┤
│    6728524     │
│ (6.73 million) │
└────────────────┘

(main)> duckdb -c "select ipv4, netname, country, maintained_by, description from inetdata where '188.25.148.5'::inet BETWEEN ipv4[1] AND ipv4[2] and netname not like 'IANA-%'" ripe.duckdb
┌────────────────────────────────┬─────────────────┬─────────┬────────────────────────────┬───────────────────────────────────────┐
│              ipv4              │     netname     │ country │       maintained_by        │              description              │
│             inet[]             │     varchar     │ varchar │          varchar           │                varchar                │
├────────────────────────────────┼─────────────────┼─────────┼────────────────────────────┼───────────────────────────────────────┤
│ [188.24.0.0, 188.27.255.255]   │ RO-RDS-20070529 │ RO      │ RIPE-NCC-HM-MNT AS8708-MNT │ NULL                                  │
│ [188.24.0.0, 188.25.255.255]   │ RO-RCS-RDS      │ RO      │ AS8708-MNT                 │ RCS & RDS Business City: Bucharest    │
│ [188.25.144.0, 188.25.151.255] │ RO-RESIDENTIAL  │ RO      │ AS8708-MNT                 │ RCS & RDS Residential City: Bucuresti │
└────────────────────────────────┴─────────────────┴─────────┴────────────────────────────┴───────────────────────────────────────┘
```

## build single-file executable

```sh
(main)> bun build ./ripe-tools.ts --compile --outfile ripe-tools

(main)> ./ripe-tools --help

RIPE Database CSV Generator

Usage: bun ripe-tools.ts [options]
...
```

## CLI arguments

```sh
Options:
  -d, --download              Download RIR database files before processing
  -o, --output <file>         Output to file instead of stdout
  --data-dir <dir>            Data directory (default: data)
  --config <file>             YAML configuration file (default: sources.yaml)
  --continue                  Skip files that already exist and haven't changed in size
  --strict                    Strict mode: fail on missing files or download errors
  -h, --help                  Show this help
```

## Configuration

The tool supports YAML configuration files to customize which databases to download and process. By default, it looks for `sources.yaml` in the current directory.

### Configuration File Format

```yaml
# RIR Database Download Sources Configuration
sources:
  - name: "RIPE IPv4 Database"
    url: "https://ftp.ripe.net/ripe/dbase/split/ripe.db.inetnum.gz"
    filename: "ripe.db.inetnum.gz"
    description: "Réseaux IP Européens IPv4 database"

  - name: "RIPE IPv6 Database"
    url: "https://ftp.ripe.net/ripe/dbase/split/ripe.db.inet6num.gz"
    filename: "ripe.db.inet6num.gz"
    description: "Réseaux IP Européens IPv6 database"

# Processing order - determines the order files are processed
processing_order:
  - "ripe.db.inetnum.gz"
  - "ripe.db.inet6num.gz"

# Default settings
defaults:
  data_directory: "data"
  retry_attempts: 3
  timeout_seconds: 300
```

### Using Custom Configuration

```sh
# Use a custom configuration file
bun ripe-tools.ts --config sources-ripe-only.yaml --download

# Process only RIPE databases
bun ripe-tools.ts --config sources-ripe-only.yaml -d -o ripe_only.csv
```

### Available Sources

The default configuration includes databases from all major RIRs:
- **AFRINIC**: African Network Information Centre
- **APNIC**: Asia-Pacific Network Information Centre (IPv4 and IPv6)
- **ARIN**: American Registry for Internet Numbers
- **LACNIC**: Latin America and Caribbean Network Information Centre
- **RIPE**: Réseaux IP Européens (IPv4 and IPv6)
