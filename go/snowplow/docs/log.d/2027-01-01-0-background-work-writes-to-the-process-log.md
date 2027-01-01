## 2027-01-01: two kinds of background work write to snowplow's own log only

While a page is open, snowplow tries a failed refresh again, and it computes an answer again that was made from an old part. Both ran without the process's log in their context. So each question about rights wrote a DEBUG line to stderr, and so did the resolver, whatever `LOG_LEVEL` was. These lines now go to the process's log and follow its level, as those of every other refresh do.
