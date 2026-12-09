SELECT
  row_to_json(label_data) label
  FROM (
    SELECT
      label.gid AS Id,
      array(
        SELECT gid
          FROM label_gid_redirect
         WHERE label_gid_redirect.new_id = label.id
      ) AS OldIds,
      label.name AS Name,
      (
        SELECT la.name
          FROM label_alias la
         WHERE la.label = label.id
           AND (
             (la.locale LIKE 'en%' AND la.primary_for_locale)
             OR (
               (la.type IS NULL OR la.type = 1)
               AND (la.locale IS NULL OR la.locale LIKE 'en%')
               AND la.name ~ '[A-Za-z]'
               AND la.name !~ '[^\x00-\x7F\u00C0-\u024F\u1E00-\u1EFF]'
             )
           )
         ORDER BY
           (la.locale LIKE 'en%' AND la.primary_for_locale) DESC,
           (la.locale = 'en') DESC,
           (la.locale LIKE 'en%') DESC,
           (la.type = 1) DESC,
           la.type NULLS LAST,
           la.id ASC
         LIMIT 1
      ) AS EnglishName,
      array(
        SELECT name
          FROM label_alias
         WHERE label_alias.label = label.id
           AND (label_alias.type IS NULL OR label_alias.type = 1)
      ) AS Aliases,
      label_type.name AS Type,
      COALESCE(
        (
          SELECT iso.code
            FROM iso_3166_1 iso
           WHERE iso.area = label.area
           ORDER BY iso.code ASC
           LIMIT 1
        ),
        area.name
      ) AS Country,
      label.comment AS Disambiguation,
      array(
        SELECT url.url
          FROM url
               JOIN l_label_url ON l_label_url.entity0 = label.id AND l_label_url.entity1 = url.id
      ) AS Links,
      (
        SELECT COALESCE(json_agg(row_to_json(rg_data)), '[]'::json)
          FROM (
            SELECT DISTINCT ON (release_group.gid)
              release_group.gid AS Id,
              NULLIF(BTRIM(release_label.catalog_number), '') AS CatalogNumber
              FROM release_label
                   JOIN release ON release.id = release_label.release
                   JOIN release_group ON release_group.id = release.release_group
                   LEFT JOIN release_status ON release_status.id = release.status
             WHERE release_label.label = label.id
             ORDER BY release_group.gid,
                      (release_status.name = 'Official') DESC NULLS LAST,
                      (NULLIF(BTRIM(release_label.catalog_number), '') IS NULL) ASC,
                      release.id ASC
          ) rg_data
      ) AS ReleaseGroups
      FROM label
           LEFT JOIN label_type ON label.type = label_type.id
           LEFT JOIN area ON label.area = area.id
     WHERE label.gid = ANY($1::uuid[])
  ) label_data;
