# The TikTok Research Tool

**A simple, powerful tool for collecting TikTok data for academic research, no coding required.**

This tool provides a browser-based interface for the [TikTok Research API](https://developers.tiktok.com/products/research-api/), making it straightforward to build systematic datasets from TikTok without needing to write any code. It was developed at the University of Birmingham by **Dr Alex Christiansen** to be shared with colleagues in the humanities and social sciences (and in the hope of limiting the number of papers that rely solely on the "top x videos using hashtag y").

An earlier, more limited version of the data collection approach implemented here was used in:

> Christiansen, A., Craythorne, S.-L., Crawford, P., Larkin, M., Gohil, A., Strutt, S., & Page, R. (2025). Multimodal Analysis of Stories Told by Mental Health Influencers on TikTok. *Health Expectations*, 28(3), e70226. https://doi.org/10.1111/hex.70226

**Please note**: this is an independent tool. It is not made, endorsed or supported by TikTok, and is not affiliated with TikTok in any way.

Also, note that since 1.1, Claude is being used experimentally to improve UI and keep the tool in line with changes to the API and TikTok TOS.

---

## **Before You Start**

This tool requires an approved **TikTok Research API** account. This is a separate application process run by TikTok, available to academic researchers at eligible institutions. If you do not yet have API access, you can apply at the [TikTok Research API page](https://developers.tiktok.com/products/research-api/). Note that ethical approval from your institution is a standard requirement of the application process and that procuring access can take a while - I'd recommend starting this as early as possible in your project.

Once you have been approved, TikTok will provide you with a **client key** and **client secret**, two strings of characters that act as your login credentials for the API. You will need these to use this tool.

---

## Quick Start (Windows)

If you are on a Windows computer, getting started takes four steps:

**Step 1: Install Python**

Python is the programming language this tool runs on. If you do not already have it, download and install it from [python.org](https://www.python.org/downloads/). Python 3.9 or higher is required, but any stable release should work.
During installation, make sure to tick the box that says **"Add Python to PATH"** before clicking Install.

**Step 2: Download this tool**

Click the green **Code** button at the top of this page, then click **Download ZIP**. Unzip the downloaded file somewhere convenient, such as your Desktop or Documents folder.

**Step 3: Launch the tool**

Open the folder you just unzipped and double-click **run_tiktok_app.bat**. A small terminal window will appear briefly, and then the tool will open automatically in your web browser. You can minimise the terminal window but do not close it, it needs to stay running in the background to keep the tool working.

**Step 4: Enter your credentials**

In the sidebar on the left, enter your TikTok Research API client key and client secret under **API credentials**. Optionally, you can click **💾 Save** to save them. You will only need to do this once, as they will be remembered for future sessions. Your credentials are stored only on your own computer and are never shared with anyone (note that sharing your credentials with people outside the specified project team goes against the Research API Terms of Service and can get your access revoked).

**Step 5: Create a project**

Also in the sidebar, choose **Create new project** and give it a name, for example the topic you are researching. Everything you collect is saved inside this project (see [Where Your Data Is Saved](#where-your-data-is-saved)).

You are now ready to collect data!

---

## Quick Start (Mac or Linux)

**Step 1: Install Python**

Download and install Python from [python.org](https://www.python.org/downloads/) if you do not already have it. Python 3.9 or higher is required, but any stable release should work.

**Step 2: Download this tool**

Click the green **Code** button at the top of this page, then click **Download ZIP**. Unzip the downloaded file somewhere convenient.

**Step 3: Install dependencies**

Open a Terminal, navigate to the folder you just unzipped, and run:

```
pip install --upgrade -r requirements
```

**Step 4: Launch the tool**

In the same Terminal window, run:

```
streamlit run tiktok_research_app.py
```

The tool will open automatically in your web browser.

**Step 5: Enter your credentials**

In the sidebar on the left, enter your TikTok Research API client key and client secret under **API credentials**. Optionally, you can click **💾 Save** to save them. You will only need to do this once, as they will be remembered for future sessions. Your credentials are stored only on your own computer and are never shared with anyone.

**Step 6: Create a project**

Also in the sidebar, choose **Create new project** and give it a name. Everything you collect is saved inside this project (see [Where Your Data Is Saved](#where-your-data-is-saved)).

---

## What Can I Collect?

The tool is organised into five modes, selectable at the top of the interface.

### Collect Video Data

This is the core mode of the tool. You can collect video metadata in two ways:

**By account**: enter a list of TikTok usernames and the tool will collect all of their videos within a date range you specify. This is useful when you have identified a set of relevant accounts and want to build a complete dataset of their content. No keywords or hashtags are needed.

**By keyword or hashtag**: build a search query from groups of keywords and hashtags. Each group is set to *must match*, *match at least one* or *exclude*, which together cover AND, OR and NOT logic. This is more similar to how most social media research tools work.

The two approaches can also be combined, e.g. for collecting videos from a set of accounts that also mention a particular keyword. Additionally, a filter can be applied to ensure a minimum level of engagement (views or comments) to ensure that the data you collect is relevant for your research.

* Video data includes: post date, username, region, video description, auto-generated transcription (voice to text), music ID, like count, comment count, share count, view count, hashtags, AIGC (AI-generated content) labels, and more.
* Note that the TikTok API only allows queries covering 30 days at a time, and within each query it returns the newest videos first. The tool splits your date range into days, weeks or months, and you can limit how many pages are collected for each, so that a few busy days don't use up your requests before earlier days are reached.

### Collect Comment Data

Once you have collected video data, you can use this mode to collect the comments on those videos. You can pick video data you have collected in the current project (or upload a video CSV), optionally sample it down to a manageable number of videos, and then fetch all available comments. Comment data includes the comment text, like count, timestamp and reply count.

Replies to comments can be collected too, but following changes to the API, this has to be done seperately by ticking **Include replies**. This will go through the comments, check for replies, and add the to the output. However, since it uses a request for each comment, this will use many more requests than the comments themselves. To that end, I suggest limiting reply collections to videos that are of particular interest when working with bigger datasets. Replies are saved alongside the comments, with the text of the comment they reply to, so comment threads can be reconstructed.

The tool shows an estimate of how many API requests a collection run will use before you start, so you can manage your daily allowance (1,000 requests per day, shared across all modes except follower/following requests).

### Collect User Data

Query user-level information for a list of accounts, including their profile info, pinned videos, liked videos, followers, and following lists.

### Collect Playlist Data

Retrieve the metadata and full video ID list for one or more TikTok playlists, using the numeric playlist ID from the playlist URL.

### Collect TikTok Shop Data

Query TikTok Shop data for shops operating in the EU, including shop details, product listings, and customer reviews. Can be run step by step or as a single workflow from shop name through to reviews.

---

## Where Your Data Is Saved

Everything you collect is saved in a **project**, which you choose or create in the sidebar. Each project has a folder for each kind of data (`video_data`, `comment_data`, `user_data`, `playlist_data` and `shop_data`), and each time you collect data it is saved as a **collection** inside the right folder: one named dataset, such as `video_data/climate_20260101-20260131`.

Alongside the data, each collection keeps a record of the settings and exact query used and a log of every run, which is useful when documenting how a dataset was built for a methods section.

If a collection run stops because the daily request limit has been reached, just run it again with the same settings after midnight UTC: the tool selects the same collection and carries on where it stopped.

Projects are kept in a folder called `TikTok Projects` next to the tool. You can choose a different location in the sidebar.

---

## Saving Query Presets

If you have a query you want to run again in future, for example a particular combination of accounts or keywords, you can save it as a named preset under **Load or save settings** in Collect Video Data. Presets are stored locally in a file called `tiktok_presets.json` in the same folder as the tool and can be used in any project.

---

## API Rate Limits

The TikTok Research API allows **1,000 requests per day** (reset at midnight UTC), shared across all endpoints. Each request returns up to 100 records, giving a theoretical maximum of 100,000 records per day. The tool displays request estimates before collection runs where possible.

For followers and following endpoints, the daily limit is 20,000 requests.

When the limit is reached, the run stops and keeps everything collected so far. Running it again the next day continues where it stopped.

---

## Terms of Service and Research Ethics

This tool collects data through TikTok's official research infrastructure meaning no scraping or unofficial access is used. Use of the tool requires compliance with the [TikTok Research API Terms of Service](https://developers.tiktok.com/doc/research-api-get-started), which include restrictions on how long data can be stored, prohibitions on re-identifying individual users, and limits on commercial use. You are responsible for ensuring your research complies with these terms.

You should also consult your institution's research ethics board regarding data handling, storage periods, and any applicable data protection regulations (including GDPR where relevant) before beginning data collection. Note that ethical approval is also a standard requirement of the TikTok Research API application process itself.

All data collected by this tool is saved locally to your own computer. Nothing is uploaded or shared remotely.

---

## Known Limitations

- **Metadata only**: the API provides video metadata but not video files or audio. The voice-to-text transcription field provides a text version of spoken content where available. I am well aware that there are ways to get around this, but those would break the TikTok ToS.
- **Engagement metric discrepancies**: figures for views, likes and other metrics may differ from what is shown on the TikTok platform, as the API uses archived data. See [Pearson et al. (2024)](https://doi.org/10.1080/1369118X.2024.2420032) for a detailed audit of these discrepancies.
- **Indexing delay**: new videos can take up to 48 hours to appear in API results, which limits applicability for real-time data collection.
- **Unavailable accounts**: some accounts may return errors even when publicly visible. The tool identifies these automatically and continues collecting from the remaining accounts.
- **TikTok Shop**: shop data is only available for shops operating in the EU.

---
## What's New

See [CHANGELOG.md](CHANGELOG.md) for changes in each version, including notes on upgrading from version 1.0.

---
## Citing This Tool

If you use this tool in your research, please cite it as:

> Christiansen, A. (2026). TikTok Research Tools [Software]. University of Birmingham. https://doi.org/10.5281/zenodo.19606638

A methods paper describing the account-centric corpus construction approach this tool supports is currently in preparation. A citation will be added here on publication.

---

## Licence

MIT License, see `LICENSE` for details.

---

## Contact

For questions, bug reports, or feedback, please open an issue on this repository or contact me at a.l.christiansen@bham.ac.uk
