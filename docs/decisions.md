# Design Decisions

Why the pipeline is built this way, and what each choice costs. Newest decisions go at the bottom.

## 1. One Docker Image for Every Python and Spark Service

**Status:** in use

**Problem:** PySpark needs the same Python version on the driver and every worker. The Spark base image
ships Python 3.10, while this project uses 3.12.

**Decision:** build one image with its own Python 3.12, and give each service a different start command.

**Trade-off:** the producer's image is larger than it needs to be, because it also contains Spark.

## 2. Spark 4.1.4 With Delta 4.4.1

**Status:** in use, upgraded from Spark 4.1.1 and Delta 4.2.0. The same kill test now passes.

**Problem:** killing the Bronze job in the middle of a batch showed a bug in Spark 4.1.1. After a restart,
Spark repeats the unfinished batch and then crashes while reporting Kafka metrics
([SPARK-57438](https://issues.apache.org/jira/browse/SPARK-57438)). With two queries in one job, each
crash interrupted the other query, so the job kept restarting.

**Decision:** move to Spark 4.1.4, the first 4.1 release with the fix, and to Delta 4.4.1, which supports it.
Delta 4.2.0 only accepts PySpark up to 4.1.1.

**Trade-off:** Spark, the Kafka connector and Delta have to be upgraded together.

## 3. Detect Broken JSON With the Corrupt-Record Column

**Status:** in use

**Problem:** the first design treated a null parse result as broken JSON. In testing, Spark's `from_json`
returned a row with empty fields instead of null, so broken events would have passed that check.

**Decision:** ask Spark to report unparseable input in a corrupt-record column. Then check for missing
fields and unknown event types. Each rejected event gets one reason: `malformed_json`, `missing_field`
or `invalid_event_type`.

**Trade-off:** an unreadable timestamp is also reported as `malformed_json`, even if the rest of the JSON
is fine. The original text is kept, so the real cause can still be found.

## 4. Separate Streaming Queries for Valid and Rejected Events

**Status:** in use

**Problem:** one stream has to fill two tables without duplicates after a restart.

**Decision:** run one streaming query per table, each with its own checkpoint. Delta remembers which
batches it has already written, so a repeated batch is skipped.

**Trade-off:** Kafka is read twice, and one table can briefly be ahead of the other. This only prevents
duplicates between Kafka and Delta: if the producer creates the same event twice, both are stored.

**Test:** the job was killed three times in the middle of a batch and restarted once normally. Afterwards
Kafka held 3,473 events, and the two tables together held the same 3,473 (3,410 valid, 63 rejected), with
no duplicate or missing Kafka positions.

## 5. Keep Kafka Data and Checkpoints Together

**Status:** in use

**Problem:** Spark's checkpoints store positions in Kafka. If Kafka's data is deleted but the checkpoints
survive, they point to events that no longer exist.

**Decision:** store both in named Docker volumes, so `docker compose down` keeps both and
`docker compose down -v` removes both.

**Trade-off:** starting clean needs the explicit `-v` flag.

## 6. Abandoned-Cart Alerts May Be Sent Twice

**Status:** in use

**Problem:** Spark sends alerts to Kafka first and saves its progress afterwards. If it crashes in between,
the same alerts are sent again. Delta can skip a repeated batch, but Kafka cannot.

**Decision:** accept repeats and make them recognisable. Each alert has an `alert_id` calculated from the
shopper and the session start, so the same session always gets the same ID.

**Trade-off:** every consumer has to ignore IDs it has already seen.

**Test:** the job's last progress marker was removed to imitate a crash at that moment. Kafka then held 165
alerts with 162 unique IDs, matching the 162 abandoned sessions in Silver.

## 7. Simulated Shoppers Make Visits

**Status:** in use

**Problem:** the first producer picked one of 60 users at random, 10 times a second. Each user clicked
about every 6 seconds and was never quiet for the 15 minutes that end a session. No session would have
closed, so the Silver table would have stayed empty.

**Decision:** shoppers now make visits of 3 to 13 events, then stay away for 20 to 30 minutes. The number of
shoppers is calculated from the event rate. Late events keep their real time and are delivered 5 to 15
minutes later. Previously they were given an earlier time, which could join two separate visits.

**Trade-off:** late events wait in the producer's memory. A normal stop sends them, but a forced kill loses
them.

## 8. A Cart Is Abandoned Only if Something Is Left in It

**Status:** in use

**Problem:** the first design flagged every session with an added item and no purchase. A shopper who added
an item and then removed it would have been reported, although the cart was empty.

**Decision:** a session is abandoned if nothing was bought and at least one item is still in the cart. The
check compares event times, so events that arrive out of order give the same result.

**Trade-off:** Spark has to remember the cart events of every open session, not just counts. A shopper who
buys and then adds another item is not reported.

## 9. Write Each Silver Session Once, After It Closes

**Status:** in use

**Problem:** a session keeps changing while the shopper is active, and events can arrive late.

**Decision:** wait 15 quiet minutes, plus 10 minutes for late events, then write the session once. Silver is
append-only, so it uses the same restart protection as Bronze and does not need a merge.

**Trade-off:** an abandoned cart is known about 25 minutes after the last click. If traffic stops completely,
the last sessions stay open until new events arrive.

**Test:** the job was killed three times in the middle of a batch, using demo mode's shorter times. All 177
finished sessions matched a separate recalculation from Bronze, with none missing or duplicated.

## 10. Containers Do Not Restart by Themselves

**Status:** in use

**Problem:** with the `on-failure` policy, Docker restarted the Bronze job whenever Docker itself started,
even without Kafka running.

**Decision:** use no restart policy, so the stack only runs when it is started on purpose.

**Trade-off:** a crashed job stays down until someone starts it. A production setup would need a supervisor.

## 11. A Purchase Counts Only for the Category That Was Bought

**Status:** in use

**Problem:** one session can touch several categories. Counting its purchase for all of them would make
categories look better than they are.

**Decision:** Silver records which items were bought and which were left in the cart. Gold counts a session in
every category the shopper touched, but as converted or abandoned only in the categories of those items.

**Trade-off:** Spark's saved state is larger, and conversion rates are lower than with the simple method. A
session that touches three categories appears in three rows, so totals must not be added up across
categories.

## 12. Gold Stores Totals, Not Increments

**Status:** in use

**Problem:** a batch repeated after a crash must not be counted twice.

**Decision:** Spark keeps a running total for each hour and category, and merges that total into the table.
Writing the same total again has no effect.

**Trade-off:** Spark has to remember the totals of recent hours. A session that reaches Gold more than about an
hour late may be left out.

**Test:** the job was killed twice while writing metrics. All 60 rows then matched a separate recalculation
from 1,206 Silver sessions. Processing all of Silver again updated all 60 rows and changed no values.

## 13. The Dashboard Reads Delta Without Spark

**Status:** in use

**Problem:** the dashboard only reads small tables. A Spark session would add Java, about a gigabyte of
memory and a slow start.

**Decision:** read the tables with the `deltalake` library and mount the storage as read-only. Overall numbers
come from Silver, because a session appears in several Gold rows when it touches several categories.

**Trade-off:** the dashboard loads the selected sessions into memory, which would need another approach with
much more data.

## 14. Two Delta Snapshot Tasks Instead of 50

**Status:** in use

**Problem:** batches of about 100 rows took up to 27 seconds. After each write, Delta rebuilds its list of the
table's files in 50 tasks by default. Stages with 50 tasks used 87 to 89% of all task time in every job.

**Decision:** use 2 tasks, which suits tables with a few hundred files and jobs with one or two cores. Memory
limits were also lowered so that the whole stack fits on a 16 GB laptop with less swapping.

**Test:** measured in demo mode over four minutes each. The two changes were measured together, and the runs
were not back to back, so the numbers show their combined effect.

| | Before | After | After, 5x traffic and one very busy user |
|---|---|---|---|
| Bronze batch, median (slowest) | 13.3 s (27.2 s) | 3.8 s (7.0 s) | 2.3 s (3.8 s) |
| Silver batch, median (slowest) | 8.1 s (25.1 s) | 3.2 s (5.9 s) | 2.4 s (3.9 s) |
| Gold metrics batch, median (slowest) | 6.1 s (12.2 s) | 3.4 s (5.7 s) | 2.2 s (4.3 s) |
| Last click to alert, median (slowest) | 134 s (162 s) | 126 s (130 s) | 125 s (130 s) |

At least 90 seconds of the alert delay are intentional: a session closes after 1 quiet minute plus a
30-second watermark. Afterwards, all 7,111 closed sessions matched a separate recalculation from Bronze.

**Trade-off:** much larger tables would need more tasks again, through `DELTA_SNAPSHOT_PARTITIONS`.

## 15. The Producer Stops When Events Cannot Be Delivered

**Status:** in use

**Problem:** Kafka stalled for about 19 seconds when memory was short. It recovered, but the producer kept
believing there was no partition leader. It lost events while still reporting progress.

**Decision:** refresh Kafka's metadata every 10 seconds, and exit with an error if any event is not delivered.
The broker also waits 60 seconds before it is declared dead, because no other broker could take over.

**Test:** Kafka was paused for 40 seconds. The old producer sent nothing in the 70 seconds after Kafka came
back. The new one was sending again within 40 seconds, with no failed deliveries.

**Trade-off:** the producer does not restart by itself, so a long Kafka outage needs a manual restart.

## 16. Small Files Are Merged by a Separate Job

**Status:** in use, run by hand

**Problem:** every batch adds a few files of about 6 KB. After about 360 batches, Silver had 1,018 files for
about 8,000 sessions, and reading it took about 3 seconds.

**Decision:** a maintenance job merges the files of Bronze and Silver and deletes files that have been unused
for 7 days. `VACUUM` lists a folder in 10,000 tasks by default, which took over a minute for the first table,
so the job uses 4. Gold is not merged: it has about 15 files, and merging could conflict with the Gold job's updates.
Z-ordering is left out because each table fits in a single file.

**Test:**

- Run next to the pipeline, it took Silver from 1,018 files to 27, and reading fell from about 3 seconds to
  0.13. No job failed, and all 378 abandoned carts got exactly one alert. The laptop was overloaded, though,
  and the run took more than 5 minutes.
- Run with the pipeline stopped, it took about 1 minute and left one file per merged table. All 8,617 sessions were
  identical before and after.
- Batch times did not clearly improve. The gain is in reading the tables.

**Trade-off:** someone has to run it. A stream that has not read the original files within 7 days of a merge
could fail once a later run deletes them, so the streaming jobs should catch up between runs.

## 17. Each Bronze Batch Reads at Most 10,000 Events

**Status:** in use

**Problem:** after downtime, everything waiting in Kafka would arrive as one huge batch.

**Decision:** limit each batch with `maxOffsetsPerTrigger`.

**Test:** 30,000 events were sent while Spark was off. Bronze read them in three batches of about 10,000 and
caught up in about 75 seconds. No event was lost or duplicated.

**Trade-off:** the limit covers Kafka only. Silver reads whole Bronze files, and took 19,604 events in one batch.

## 18. Each Spark Job Publishes Its Own Metrics

**Status:** in use, optional

**Problem:** a slow batch or a stalled Kafka could only be found by searching logs. The usual Kafka exporter
cannot show how far Spark is behind, because Spark keeps its position in its checkpoints and not in Kafka.

**Decision:** a listener in each job copies Spark's report on every batch to a small page that Prometheus
reads. The exporter only supplies Kafka's newest position. The backlog is the difference between the two, so
it keeps counting while Bronze is stopped.

**Test:** Bronze was stopped for about 90 seconds. The backlog rose from about 100 to about 1,600 events, then returned to
normal once Bronze had finished its first batches. All 107,796 events were stored exactly once, and all 13,139
closed sessions matched a separate recalculation.

**Trade-off:** the charts show problems, but nobody is notified. A stream without new data keeps showing the
duration of its last batch.
