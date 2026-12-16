SELECT 'sampled', sampled.gid::text, count(DISTINCT l.entity0)
  FROM l_recording_recording l
  JOIN link k ON k.id = l.link
  JOIN link_type lt ON lt.id = k.link_type
  JOIN recording sampled ON sampled.id = l.entity1
 WHERE lt.name = 'samples material'
 GROUP BY sampled.gid
UNION ALL
SELECT 'cover', r.gid::text, 1
  FROM l_recording_work l
  JOIN link k ON k.id = l.link
  JOIN link_type lt ON lt.id = k.link_type
  JOIN link_attribute la ON la.link = k.id
  JOIN link_attribute_type lat ON lat.id = la.attribute_type
  JOIN recording r ON r.id = l.entity0
 WHERE lt.name = 'performance' AND lat.name = 'cover'
 GROUP BY r.gid
