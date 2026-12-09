SELECT DISTINCT label.gid
  FROM label
 WHERE label.last_updated >= $1
UNION
SELECT DISTINCT label.gid
  FROM label
       JOIN release_label ON release_label.label = label.id
       JOIN release ON release.id = release_label.release
 WHERE release.last_updated >= $1;
