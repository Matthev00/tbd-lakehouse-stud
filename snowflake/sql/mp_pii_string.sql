CASE
  -- Only the primary role counts: secondary roles must never unmask data.
  WHEN CURRENT_ROLE() IN (${raw_roles}) THEN val
  WHEN CURRENT_ROLE() = 'SUPPORT' THEN
    CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('${tag}')
      WHEN 'NAME'  THEN LEFT(val, 1) || '***'
      WHEN 'EMAIL' THEN '***@' || SPLIT_PART(val, '@', 2)
      WHEN 'PHONE' THEN '***' || RIGHT(REGEXP_REPLACE(val, '[^0-9]', ''), 4)
      WHEN 'IP'    THEN SPLIT_PART(val, '.', 1) || '.' || SPLIT_PART(val, '.', 2) || '.x.x'
      WHEN 'CARD'  THEN val
      ELSE '***'
    END
  -- Marketing may segment customers but must not identify them.
  WHEN CURRENT_ROLE() = 'MARKETING' THEN
    CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('${tag}')
      WHEN 'NAME'  THEN REGEXP_REPLACE(val, '(.).', '\\1*')
      WHEN 'EMAIL' THEN 'u_' || LEFT(SHA2(LOWER(val)), 10) || '@' || SPLIT_PART(val, '@', 2)
      WHEN 'IP'    THEN SPLIT_PART(val, '.', 1) || '.' || SPLIT_PART(val, '.', 2) || '.0.0'
      ELSE '***'
    END
  ELSE '***'
END
