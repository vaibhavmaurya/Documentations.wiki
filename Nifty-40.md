# Nifty 50 Morning Brief: Design Document

**Workflow:** Nifty 50 Morning Brief (`wy37qwVxfWQHS2lW`)
**Platform:** n8n Cloud
**Status:** Fully built but not live yet (see section 10)
**Last reviewed:** 9 Oct 2026

---

## 1. Purpose

Every weekday before the market opens, the workflow builds a brief on the Nifty 50 from Indian financial news. It:

1. Collects news from the last 18 hours from Indian business and exchange sources.
2. Uses an LLM to score each article's sentiment and market impact.
3. Combines the scores into **economy**, **sector** and **stock** sentiment, each with a recommendation.
4. Posts the brief to Slack, with the supporting articles in a thread.
5. Saves the article-level and recommendation-level results to n8n Data Tables for history and analysis.

> **Disclaimer:** Signals come from news sentiment only. They do not use price, volume, technical or fundamental data. This is not investment advice.

---

## 2. High-level architecture

```
Schedule (Mon–Fri 07:30 IST)
        │
  Start News Collection
        │
  ┌─────┼──────┬──────┬──────┬──────┬──────┐
 ET    ET     ET    Money-  BS     BS     NSE
Mkts  Stocks Econ   control Cos   Econ   Announcements
  └─────┴──────┴──────┴──────┴──────┴──────┘
        │
  Combine All News (Merge, append, 7 inputs)
        │
  Prepare Articles (Code)
        │
  Analyse News Sentiment (OpenAI GPT-5-mini, structured JSON)
        │
  Score & Recommend (Code)
        │
   ┌────┴──────────────────────────┐
   │ Slack branch                  │ Storage branch
   │                               │
 Post Morning Brief            Split Analysed Articles
   │                               │
 Prepare Evidence Replies      Save Articles (Data Table)
   │                               │
 One Reply per Sector/Stock    Load Recommendations
   │                               │
 Post Evidence in Thread       Split Recommendations
                                   │
                               Save Recommendations (Data Table)
```

---

## 3. Trigger

| Setting | Value |
|---|---|
| Node | Weekdays 7:30 AM IST (Schedule Trigger) |
| Cron | `0 30 7 * * 1-5` |
| Workflow timezone | `Asia/Kolkata` |
| Market holidays | Not handled. The workflow also runs on NSE holidays that fall on weekdays. |

---

## 4. News sources

| Node | Source | Feed |
|---|---|---|
| ET Markets News | Economic Times | `economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms` |
| ET Stocks News | Economic Times | `.../markets/stocks/rssfeeds/2146842.cms` |
| ET Economy News | Economic Times | `.../news/economy/rssfeeds/1373380680.cms` |
| Moneycontrol News | Moneycontrol (via Google News) | `news.google.com/rss/search?q=site:moneycontrol.com+when:1d` |
| Business Standard Companies | Business Standard | `business-standard.com/rss/companies-101.rss` |
| Business Standard Economy | Business Standard | `business-standard.com/rss/economy-102.rss` |
| NSE Announcements | NSE corporate filings | `nsearchives.nseindia.com/content/RSS/Online_announcements.xml` |

All seven feeds run in parallel. A Merge node (append mode) combines them into one list.

---

## 5. Article preparation (Code: *Prepare Articles*)

### 5.1 Settings

| Setting | Value |
|---|---|
| `WINDOW_HOURS` | 18 |
| `MAX_ARTICLES` | 80 |
| `MAX_NSE` | 15 NSE filings per run |
| Description length | 400 characters |

### 5.2 Processing steps

1. **Check required fields:** skip items with no `title` or `link`.
2. **Tag the source** from the link or title: Economic Times, Business Standard, NSE or Moneycontrol. Items that match none are dropped.
3. **Clean up Moneycontrol titles:** remove the trailing "- Moneycontrol.com".
4. **Filter NSE filings:**
   - Match the filing company to a Nifty 50 company using cleaned-up names, including legal-name aliases for ONGC, Adani Ports and Tata Motors.
   - Drop routine filings that match: trading window, compliance certificate, Reg 74(5), loss of share or duplicate share, newspaper publication, ESOP/ESOS, allotment of securities.
   - Rewrite the title as `<Company> (<TICKER>) - <Subject>`.
5. **Parse dates:** NSE dates (`dd-MMM-yyyy HH:mm:ss`) are read as IST. All other feeds use `isoDate` or `pubDate`.
6. **Apply the time window:** keep articles aged between -1 and 18 hours.
7. **Remove duplicates:** compare titles after lowercasing and keeping only letters and digits (first 80 characters).
8. **Clean descriptions:** strip HTML, collapse whitespace and cut to 400 characters. Moneycontrol descriptions that only repeat the title are cleared.
9. **Sort and cap:** sort newest first, keep the first 80 and give each a `ref` number (1–80).

### 5.3 Nifty 50 company list

The 50 companies are hard-coded as `ticker / name / sector` across 13 sectors:

Banking, Financial Services, IT, Auto, Pharma & Healthcare, FMCG, Energy, Power, Metals & Mining, Infrastructure & Capital Goods, Telecom, Cement & Materials, Consumer & Retail.

### 5.4 Output (single item)

| Field | Description |
|---|---|
| `run_date` | IST date, `yyyy-MM-dd` |
| `run_label` | e.g. `Tue, 06 Oct 2026` |
| `window_hours`, `article_count` | Run information |
| `articles[]` | `ref, source, title, link, published_at, age_hours, description` |
| `stocks_master[]`, `sectors[]` | The company list |
| `stocks_text`, `sectors_text`, `articles_text` | Text versions used in the LLM prompt |

---

## 6. AI analysis (OpenAI: *Analyse News Sentiment*)

| Setting | Value |
|---|---|
| Node | OpenAI, Responses API (`@n8n/n8n-nodes-langchain.openAi` v2.3) |
| Model | `gpt-5-mini` |
| Reasoning effort | low |
| Max tokens | 32,000 |
| Store | false |
| Output | Strict JSON schema `news_analysis` |

### 6.1 Per-article output

| Field | Type | Rules |
|---|---|---|
| `ref` | int | Same as the input article |
| `summary` | string | 1–2 factual sentences, at most 30 words |
| `sentiment` | int | −5 to +5; 0 if neutral or irrelevant |
| `reason` | string | Why the news is positive or negative, at most 20 words |
| `impact_type` | enum | `results_guidance`, `regulatory`, `orders_ma_contracts`, `macro`, `management_change`, `analyst_rating`, `general` |
| `market_impact` | enum | `High`, `Medium`, `Low` |
| `stocks` | string[] | Nifty 50 tickers only; never made up |
| `sectors` | string[] | From the 13-sector list only |
| `is_macro` | bool | Indian economy, monetary policy, government finances, FII/DII flows, commodities, currency or global markets |

News about companies outside the Nifty 50, with no sector or economy relevance, must get sentiment 0, Low impact and empty arrays.

---

## 7. Scoring and recommendations (Code: *Score & Recommend*)

### 7.1 Article weight

```
weight = source_w × recency_w × impact_type_w × market_impact_w
weighted_score = sentiment × weight
```

| Source | Weight |
|---|---|
| NSE | 1.2 |
| Economic Times / Moneycontrol / Business Standard | 1.0 |

| Article age | Recency weight |
|---|---|
| ≤ 6 h | 1.0 |
| ≤ 12 h | 0.8 |
| > 12 h | 0.6 |

| Impact type | Weight |
|---|---|
| results_guidance | 1.5 |
| regulatory | 1.4 |
| orders_ma_contracts | 1.3 |
| macro | 1.2 |
| management_change | 1.1 |
| analyst_rating | 1.0 |
| general | 0.7 |

| Market impact | Weight |
|---|---|
| High | 1.5 |
| Medium | 1.0 |
| Low | 0.5 |

Checks on the LLM output:
- Sentiment is rounded and kept between −5 and +5.
- Unknown enum values fall back to `general` and `Low`.
- Tickers and sectors not on the lists are removed.
- Each stock's sector is added to the article's sectors automatically.

### 7.2 Combining scores for the economy, a sector or a stock

For each group (economy = articles with `is_macro`; sector = articles tagged with that sector; stock = articles tagged with that ticker):

1. **Relevant articles:** those with `sentiment ≠ 0` or `market_impact ≠ Low`. If there are none, all of the group's articles are used.
2. **Score:** `Σ(sentiment × weight) / Σ(weight)`, rounded to 1 decimal.
3. **Contribution % per article:** `|sentiment × weight| / Σ|sentiment × weight| × 100`.
4. **Group impact:** the highest `market_impact` among articles that contribute at least 25%. Default is Low.
5. **Top drivers:** up to 3 articles that contribute at least 10%.

### 7.3 Sentiment labels

| Score | Label |
|---|---|
| ≥ 3 | Strongly Positive |
| 1 to < 3 | Mildly Positive |
| > −1 to < 1 | Neutral |
| > −3 to ≤ −1 | Mildly Negative |
| ≤ −3 | Strongly Negative |

### 7.4 Recommendation rules

**Stocks**

| Score | Impact High/Medium | Impact Low |
|---|---|---|
| ≥ 2 | **BUY** | HOLD (positive watch) |
| ≤ −2 | **AVOID** | HOLD (negative watch) |
| otherwise | HOLD | HOLD |

Nifty 50 stocks with no news are listed as **"No significant news - HOLD"**.

**Sectors and economy**

| Score | Impact High/Medium | Impact Low |
|---|---|---|
| ≥ 2 | Positive bias | Neutral (positive watch) |
| ≤ −2 | Negative bias | Neutral (negative watch) |
| otherwise | Neutral bias | Neutral bias |

If there is no macro news, the economy shows "Neutral bias (no macro news)".

---

## 8. Slack output

| Setting | Value |
|---|---|
| Nodes | Post Morning Brief, Post Evidence in Thread (Slack v2.7, OAuth2) |
| Formatting | mrkdwn on; link and media previews off; no link back to the workflow |

### 8.1 Main message

1. **Header:** "Nifty 50 Morning Brief - \<date\>", the number of articles analysed and the sources.
2. **ECONOMY SENTIMENT:** a table of supporting articles, then the score, label, impact with its drivers, and the recommendation.
3. **SECTOR SENTIMENT:** a table with one row per sector: `Sector | Score | Impact | Recommendation`, sorted by score.
4. **STOCK RECOMMENDATIONS:** a table with one row per stock that had news: `Stock | Score | Impact | Recommendation`, followed by the list of stocks with no news (HOLD).
5. **Footer:** a pointer to the thread and the disclaimer.

### 8.2 Thread replies

There is one reply per sector and one per stock that had news:
- A table of up to 6 articles: `# | Title | Summary | Why +/- | Score | Impact`, sorted by contribution
- Numbered source links
- A note "+N more articles" when there are more than 6
- The score, impact with drivers, and recommendation

The reply flow is: Set node (`threads`, plus `thread_ts` taken from the main message's `message_timestamp` or `message.ts`) → Split Out (one item per reply) → Slack post with `thread_ts`.

---

## 9. Data storage (n8n Data Tables)

### 9.1 `stock_brief_articles` (`xKeDC9RrHYzzcRM9`)

| Column | Description |
|---|---|
| run_date | IST run date |
| article_ref | `<run_date>-<ref>` |
| source, title, link, published_at | Article details |
| summary, reason | LLM output |
| sentiment | −5 to +5 |
| impact_type | Readable label (e.g. "Results/Guidance") |
| market_impact | High / Medium / Low |
| stocks, sectors | Comma-separated |
| is_macro | bool |
| weighted_score | sentiment × weight |

### 9.2 `stock_brief_recommendations` (`7D4IJvGBBlc5IquL`)

| Column | Description |
|---|---|
| run_date | IST run date |
| entity_type | `economy` / `sector` / `stock` |
| entity_id | `INDIA`, sector name or ticker |
| sentiment_score, sentiment_label | Combined result |
| market_impact | Group impact |
| recommendation | Result of the rules in 7.4 |
| top_drivers | Up to 3 headlines with their % share |
| article_count | Number of articles in the group |
| signals_used | `news_sentiment` |

Both tables are written with **insert** (bulk-optimised). Columns are mapped automatically.

---

## 10. Current status

| Area | Status |
|---|---|
| Workflow logic (all 23 nodes) | Done |
| News collection, article preparation, Data Table writes | Ran for real on 6 Oct 2026 |
| OpenAI analysis | Simulated in testing; not yet run against the real model |
| Slack posting | **Pending.** No Slack account connected and no channel picked on both Slack nodes |
| Real end-to-end run | **Pending** |
| Published (schedule active) | **Pending.** Not published |

---

## 11. Known issues and planned improvements

| # | Issue | Effect | Suggested fix |
|---|---|---|---|
| 1 | ET "Share Price Live Updates" pages with no text use up about 20 of the 80 slots | Less useful coverage | Filter out `/liveblog/` links and empty-description live-update titles |
| 2 | The Google News Moneycontrol feed brings in politics, sports and crime stories | Noise, wasted LLM tokens | Narrow the query to market sections, or filter by keywords |
| 3 | Sorting newest first with a cap of 80 means only about 3 hours of news gets in, not 18 | Overnight and US-session news is missed | Cap per source, or remove noise before applying the cap |
| 4 | Scoring trusts the LLM to return the right `ref` for each article | A summary could end up next to the wrong headline | Check the LLM's summary against the article's title, or send smaller batches |
| 5 | Running twice on the same day duplicates rows | Duplicate history | Upsert keyed on `article_ref` and on `run_date + entity_type + entity_id` |
| 6 | No error alerts | A failure goes unnoticed | Add an error workflow that sends a Slack or email alert |
| 7 | NSE holidays are not handled | The brief runs on non-trading days | Add a holiday calendar check |
| 8 | Signals are news-only | Recommendations lack price context | Optionally add price or technical data later |

---

## 12. Operations

- **Run manually:** run the workflow from n8n. It uses the current IST date and the last 18 hours of news.
- **Settings you can tune:** the constants at the top of the two Code nodes (window, caps, weights, thresholds) and the company list in *Prepare Articles*. The Nifty 50 list changes at index rebalances, so it needs updating then.
- **Credentials needed:** OpenAI API and Slack OAuth2, with permission to post in the chosen channel.
- **Cost driver:** one LLM call per run with up to 80 articles.