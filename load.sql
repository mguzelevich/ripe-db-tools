load inet;
install inet;

CREATE OR REPLACE TABLE inetdata AS
SELECT
  ip_version,

  -- IPv4: create array from start/end strings, convert to inet
  CASE
    WHEN ip_version = 'ipv4' AND ipv4_start IS NOT NULL AND ipv4_end IS NOT NULL
    THEN [ipv4_start::inet, ipv4_end::inet]
    ELSE NULL
  END AS ipv4,

  -- IPv6: already preprocessed and normalized
  CASE
    WHEN ip_version = 'ipv6' AND ipv6 IS NOT NULL
    THEN ipv6::inet
    ELSE NULL
  END AS ipv6,

  country,
  netname,
  maintained_by,
  description,
  created,
  last_modified

FROM read_csv_auto('/dev/stdin', header=true)
WHERE ip_version IN ('ipv4', 'ipv6');
