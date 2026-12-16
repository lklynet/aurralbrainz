SELECT a.gid,
       coalesce(g.name, ''),
       coalesce(at.name, ''),
       coalesce(a.begin_date_year::text, ''),
       coalesce(ar.gid::text, ''),
       coalesce(ar.name, ''),
       coalesce(art.name, ''),
       coalesce(bar.gid::text, ''),
       coalesce(bar.name, ''),
       coalesce(bart.name, '')
  FROM artist a
  LEFT JOIN gender g ON g.id = a.gender
  LEFT JOIN artist_type at ON at.id = a.type
  LEFT JOIN area ar ON ar.id = a.area
  LEFT JOIN area_type art ON art.id = ar.type
  LEFT JOIN area bar ON bar.id = a.begin_area
  LEFT JOIN area_type bart ON bart.id = bar.type
 WHERE a.gender IS NOT NULL OR a.area IS NOT NULL OR a.begin_area IS NOT NULL OR a.begin_date_year IS NOT NULL
