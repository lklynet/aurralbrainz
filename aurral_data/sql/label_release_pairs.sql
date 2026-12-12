SELECT l.gid, rg.gid
FROM release_label rl
JOIN label l ON l.id = rl.label
JOIN release r ON r.id = rl.release
JOIN release_group rg ON rg.id = r.release_group
