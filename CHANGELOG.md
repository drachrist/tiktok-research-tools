# Changelog

## 1.2.4 (December 2026)

This release brings together all changes since 1.0. It reorganises how collected data is saved, adds new ways to spread collection across dates and days, can collect comment replies, and fixes several problems that could affect the data collected with 1.0.

### Upgrading from 1.0: please read

- **Query builder results can differ from 1.0.** In 1.0, joining a group to the first one with OR actually produced an AND query, and an excluded (NOT) group whose terms were joined by AND excluded videos containing *any* of its terms. The plain-English preview did not show this. If you used either combination, your 1.0 data matches the query that was sent, not the preview. See [Query builder](#query-builder) for how it works now.
- **Output is now organised into projects and collections** instead of file paths you type in. See [Projects and collections](#projects-and-collections).
- **CSV columns have changed** for video and comment data (see [Output files](#output-files)). New data can't be added to a CSV made with 1.0, but 1.0 video CSVs can still be uploaded as the source for comment collection.
- **Presets from 1.0 are converted** when loaded. The app shows a note if a group had to change, and you can then save the preset again.
- **Requirements:** Python 3.9 or newer and Streamlit 1.39 or newer (`pip install --upgrade streamlit`).

### Projects and collections

- Everything is saved inside a **project**, chosen or created in the sidebar. Each project has a folder for each type of data: `video_data`, `comment_data`, `user_data`, `playlist_data` and `shop_data`.
- Each use of the tool saves to a **collection**: one named dataset inside the matching folder, for example `US midterms 2026/video_data/midterms_20261010-20261019/`. A collection holds the data, a `collection.json` with the settings used and a summary of every run, and a `runs` folder with a full record and log of each run.
- Collections are recognised by what they collect. When your settings match an existing collection, it is selected automatically, so a run stopped by the daily quota carries on in the same collection the next day instead of starting again.
- Comment collection lists the project's video data as sources and names the comment collection after its source, so `video_data/X` and `comment_data/X` belong together.
- Projects are kept in a `TikTok Projects` folder next to the app by default. You can choose another folder (for example a shared or synced drive) with your computer's folder browser.

### Collecting across dates

- The date range can be split into **days, weeks or months**. Within each period the API returns the newest videos first, so with large periods the most recent days could use up the page limit or the daily quota before earlier days were reached. Splitting by day spreads collection evenly across the whole range.
- Choose a fixed number of pages per period, or a **total request budget** that is divided evenly between the periods.
- Periods can be collected oldest first or newest first.
- A request estimate shows how many requests a run could need and roughly how many days of quota that is.
- An optional limit on the number of requests a single run may use, for example to keep part of the daily quota for comments.

### Resuming

- When the daily quota runs out, the run stops cleanly and saves its progress. Run it again after midnight UTC, with the same settings, and it continues where it stopped.
- Comment and user data collections remember which videos and accounts are done, so running them again later only collects what is new.

### Comment replies

- TikTok now returns only top-level comments when a video's comments are requested; replies need a separate request for each comment that has them. (Requests for a video's comments used to include replies, as in data collected in 2024.)
- **Include replies** in Collect Comment Data makes these extra requests for every comment with a `reply_count` above 0. It also works on comments already in a collection, so you can tick it and run again to add replies without collecting the comments again.
- Replies often need many more requests than the comments themselves, so the option is off by default and the request estimate shows the cost before you run.
- A new `reply_to` column holds the text of the comment a reply responds to. It is empty for top-level comments.

### Query builder

- Each keyword or hashtag group is set to **Must match**, **Match at least one** or **Exclude**. This matches how the TikTok API combines conditions, so the plain-English preview always matches the query sent.
- Terms within a group are joined by OR. In a Must match group they can be joined by AND instead; the API can't express AND in the other two kinds of group.
- `#` is removed from hashtag terms automatically.
- Deleting a group no longer removes the wrong group's content.
- Presets are saved and loaded under **Load or save settings** in Collect Video Data, which also lets you restore the exact query of an earlier video collection.

### Reliability and data quality

- Failed requests are retried from the same page, so retries no longer create duplicate rows. Rows already in a file are always skipped.
- A keyword-only query that kept failing could retry without end; it now stops cleanly.
- When a batch of usernames fails, the app only searches for a problem account when the error could come from an account. Quota, network, login and file problems stop the run instead of wrongly marking accounts as failed.
- Access tokens are renewed automatically when they expire during long runs.
- All requests have timeouts, and TikTok's error code, message and log ID are shown when something goes wrong.
- Comment collection runs in parallel safely: rows from different threads can no longer be mixed up in the file, and all threads stop if one hits the quota.

### Output files

- **Video data** has one column layout for every source (video search, pinned and liked videos). New columns: `create_time_utc`, `favorites_count`, `video_duration`, and optionally `hashtag_info_list`, `video_mention_list`, `sticker_info_list` and `effect_info_list`.
- **Comment data** columns: `video_username` (the video's creator, previously `username`), `is_reply`, `reply_to`, `reply_count` and `create_time_utc` are new or renamed.
- Readable UTC dates and times are added next to every Unix timestamp.
- List fields (such as `hashtag_names`) are saved as JSON, which R, pandas and Excel can read.
- Files are saved as UTF-8 with a byte order mark, so Excel shows emoji and accented characters correctly. CSVs saved from Excel also load correctly.
- Each run writes a JSON record (settings, exact query, requests used, which periods reached their page limit, failures and outcome) and a full log, for documenting how a dataset was collected.
- Random comment sampling takes a seed, saved in the run record, so a sample can be reproduced.

### Interface

- Explanations are behind **?** tooltips instead of on screen, so each mode is shorter and easier to scan. Warnings, errors and results still show on screen.
- The sidebar holds only the project and the API credentials, which fold away once filled in.
- Settings are kept when switching between modes.
