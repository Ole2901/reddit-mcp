# reddit-mcp

An MCP server that lets Claude and other agents read Reddit without the Reddit API. One Python file, standard library only.

Reddit has closed the usual ways in: the RSS feeds are gone since November 2026, the JSON endpoints answer 403, and there are no new API keys. This server never asks reddit.com. It reads threads from the public archive [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift), which is a few minutes behind at most, and finds them through Google, DuckDuckGo or the archive's own search.

## Install

```bash
claude mcp add reddit -s user -- python3 -I /path/to/server.py
```

It works without any key. Search gets much better with one, because only Google still indexes new Reddit threads:

| Key | Environment variable | or file | Free quota |
|---|---|---|---|
| [SerpApi](https://serpapi.com) | `SERPAPI_API_KEY` | `~/.config/reddit-mcp/serpapi-key` | 250 searches a month |
| [Serper](https://serper.dev) | `SERPER_API_KEY` | `~/.config/reddit-mcp/serper-key` | 2,500 once |

Without a key it uses DuckDuckGo, which knows Reddit only up to mid 2024, and the archive search inside single subreddits.

## Tools

| Tool | What it does |
|---|---|
| `search_reddit` | find threads, all of Reddit or selected subreddits |
| `get_threads` | read up to 10 threads at once, with reply levels and scores |
| `get_post_details` | read one thread with up to 1,000 comments |
| `search_comments` | search comments inside subreddits |
| `browse_subreddit` | hot, new or top posts of a subreddit |
| `reddit_status` | which sources work right now and how much quota is left |

## Good to know

- Scores of posts younger than about 36 hours are not final yet, the archive fills them in later.
- Requests to the archive are limited to about three per second. Please keep it that way, it is a free service run by one person.
- The same web search is cached for a week, so it costs quota only once.
- Tool descriptions and answers are in German.
