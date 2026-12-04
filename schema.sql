-- BigQuery table for the PMQ page-view Worker.
-- Replace `your_project.your_dataset` before running. Column names must match the Worker's row keys.
CREATE TABLE IF NOT EXISTS `your_project.your_dataset.pmq_page_views` (
  event_id              STRING    NOT NULL OPTIONS(description = 'Random UUID per page view; also the insertId'),
  event_ts              TIMESTAMP NOT NULL OPTIONS(description = 'Exact time the row was created: when the Worker saw the request (UTC)'),
  created_date          DATE      OPTIONS(description = 'Date the row was created, in the visitor\'s local time zone (UTC if unknown)'),
  Wicked_ID             STRING    NOT NULL OPTIONS(description = 'Wicked_ID from WKID_COOKIE: lowercase hex string (older IDs are all digits). Joins to Salesforce Lead WT ID'),
  fp_device_id          STRING    OPTIONS(description = 'Freshpaint device ID; where it came from is in fp_id_source'),
  fp_distinct_id        STRING    OPTIONS(description = 'Freshpaint distinct_id from the mp_*_perfalytics cookie'),
  fp_id_source          STRING    OPTIONS(description = 'impression_cookie | perfalytics_cookie'),
  is_new_session        BOOL      OPTIONS(description = 'True when this request created the Wicked_ID (new visitor)'),
  session_id            STRING    OPTIONS(description = 'Random UUID per session (__Host-pmq_ses)'),
  entry_reason          STRING    OPTIONS(description = 'Why this row was sent: new_visitor | new_session | new_campaign | fp_id_update (Freshpaint ID appeared mid-session)'),
  is_speculative        BOOL      OPTIONS(description = 'Chrome preloaded the page (address bar / search results); it may not have been viewed'),
  has_tracking_cookie   BOOL      OPTIONS(description = 'PMQ_TrackingData browser cookie was present'),

  host                  STRING,
  market                STRING    OPTIONS(description = 'Clinic market; same spelling as Marchex AdvertiserName'),
  page_path             STRING    OPTIONS(description = 'Path only, never the query string'),
  referrer_host         STRING    OPTIONS(description = 'External referrer host; NULL for internal navigation'),
  http_status           INT64,

  utm_source            STRING,
  utm_medium            STRING,
  utm_campaign          STRING,
  utm_term              STRING,
  utm_content           STRING,
  utm_id                STRING,
  gclid                 STRING,
  gbraid                STRING,
  wbraid                STRING,
  dclid                 STRING,
  fbclid                STRING,
  msclkid               STRING,
  ttclid                STRING,
  li_fat_id             STRING,
  ad_source             STRING    OPTIONS(description = 'Source classified from THIS URL (click ID wins over utm_source)'),
  latest_ad_source      STRING    OPTIONS(description = 'This URL, else urlParams.latest_ad_source from the cookie'),
  tracking_number       STRING    OPTIONS(description = 'Number the swap script shows for latest_ad_source'),

  cookie_created        TIMESTAMP,
  cookie_last_updated   TIMESTAMP,
  first_touch_ts        TIMESTAMP,
  first_touch_source    STRING,
  first_touch_json      STRING    OPTIONS(description = 'Full first_touch object from the cookie; use PARSE_JSON()'),

  country               STRING,
  region                STRING,
  region_code           STRING,
  city                  STRING,
  timezone              STRING,

  device_type           STRING,
  os                    STRING,
  browser               STRING,
  browser_version       STRING,
  user_agent            STRING,

  worker_version        STRING
)
PARTITION BY DATE(event_ts)
CLUSTER BY market, Wicked_ID, latest_ad_source
OPTIONS (description = 'One row per session entrance (landing page view), streamed by the PMQ Cloudflare Worker');

-- If you already created the table from an earlier version, run these instead of recreating it:
-- ALTER TABLE `your_project.your_dataset.pmq_page_views` RENAME COLUMN wt_id TO Wicked_ID;
-- ALTER TABLE `your_project.your_dataset.pmq_page_views`
--   ADD COLUMN IF NOT EXISTS session_id STRING OPTIONS(description = 'Random UUID per session (__Host-pmq_ses)'),
--   ADD COLUMN IF NOT EXISTS entry_reason STRING OPTIONS(description = 'new_visitor | new_session | new_campaign'),
--   ADD COLUMN IF NOT EXISTS is_speculative BOOL OPTIONS(description = 'Chrome preloaded the page; it may not have been viewed'),
--   ADD COLUMN IF NOT EXISTS fp_device_id STRING OPTIONS(description = 'Freshpaint device ID (fp_impression_device_id cookie)'),
--   ADD COLUMN IF NOT EXISTS created_date DATE OPTIONS(description = 'Date the row was created, in the visitor\'s local time zone'),
--   ADD COLUMN IF NOT EXISTS fp_distinct_id STRING OPTIONS(description = 'Freshpaint distinct_id from the mp_*_perfalytics cookie'),
--   ADD COLUMN IF NOT EXISTS fp_id_source STRING OPTIONS(description = 'impression_cookie | perfalytics_cookie');
