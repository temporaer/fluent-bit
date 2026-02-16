/* -*- Mode: C; tab-width: 4; indent-tabs-mode: nil; c-basic-offset: 4 -*- */

/*  Fluent Bit
 *  ==========
 *  Copyright (C) 2015-2026 The Fluent Bit Authors
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

#include <inttypes.h>
#include <string.h>

#include <cfl/cfl_time.h>

#include <fluent-bit/flb_sds.h>
#include <fluent-bit/flb_mem.h>
#include <fluent-bit/flb_hash_table.h>

#include <cmetrics/cmetrics.h>
#include <cmetrics/cmt_metric.h>
#include <cmetrics/cmt_counter.h>
#include <cmetrics/cmt_histogram.h>
#include <cmetrics/cmt_map.h>

#include "cumulative_to_delta.h"

#define FLB_C2D_KEEP 0
#define FLB_C2D_DROP 1
#define FLB_C2D_SERIES_TABLE_SIZE 1024
#define FLB_C2D_MAX_SERIES 65536
#define FLB_C2D_SERIES_TTL_SECONDS 3600
#define FLB_C2D_GC_INTERVAL_SECONDS 30

struct flb_cumulative_to_delta_series {
    int type;
    uint64_t last_timestamp;
    uint64_t last_update_timestamp;
    double last_counter_value;
    uint64_t last_hist_count;
    double last_hist_sum;
    size_t last_hist_bucket_count;
    uint64_t *last_hist_buckets;
    flb_sds_t key;
    struct cfl_list _head;
};

struct flb_cumulative_to_delta_ctx {
    int initial_value_mode;
    int drop_on_reset;
    uint64_t processor_start_timestamp;
    uint64_t gc_interval;
    uint64_t next_gc_timestamp;
    uint64_t series_ttl;
    size_t max_series;
    struct flb_hash_table *series_table;
    struct cfl_list series_list;
};

static int should_drop_initial_sample(struct flb_cumulative_to_delta_ctx *context,
                                      struct cmt_metric *sample)
{
    uint64_t sample_timestamp;

    if (context->initial_value_mode == FLB_C2D_INITIAL_VALUE_DROP) {
        return FLB_TRUE;
    }
    else if (context->initial_value_mode == FLB_C2D_INITIAL_VALUE_KEEP) {
        return FLB_FALSE;
    }

    /* cmetrics no longer exposes datapoint start timestamp, so auto mode
     * falls back to sample timestamp vs processor start time. */
    sample_timestamp = cmt_metric_get_timestamp(sample);
    if (sample_timestamp >= context->processor_start_timestamp) {
        return FLB_FALSE;
    }

    return FLB_TRUE;
}

static int series_state_update_counter(
    struct flb_cumulative_to_delta_series *state,
    uint64_t timestamp,
    double value)
{
    state->last_timestamp = timestamp;
    state->last_update_timestamp = cfl_time_now();
    state->last_counter_value = value;

    return 0;
}

static int series_state_update_histogram(
    struct flb_cumulative_to_delta_series *state,
    uint64_t timestamp,
    uint64_t count,
    double sum,
    size_t bucket_count,
    uint64_t *buckets)
{
    if (state->last_hist_bucket_count != bucket_count) {
        if (state->last_hist_buckets != NULL) {
            flb_free(state->last_hist_buckets);
            state->last_hist_buckets = NULL;
        }

        if (bucket_count > 0) {
            state->last_hist_buckets = flb_calloc(bucket_count, sizeof(uint64_t));
            if (state->last_hist_buckets == NULL) {
                return -1;
            }
        }

        state->last_hist_bucket_count = bucket_count;
    }

    if (bucket_count > 0) {
        memcpy(state->last_hist_buckets, buckets, sizeof(uint64_t) * bucket_count);
    }

    state->last_hist_count = count;
    state->last_hist_sum = sum;
    state->last_timestamp = timestamp;
    state->last_update_timestamp = cfl_time_now();

    return 0;
}

static flb_sds_t build_series_key(struct cmt_map *map, struct cmt_metric *sample)
{
    flb_sds_t key;

    key = flb_sds_create_size(cfl_sds_len(map->opts->fqname) + 64);
    if (key == NULL) {
        return NULL;
    }

    if (flb_sds_printf(&key, "%d|%s|%" PRIu64,
                       map->type,
                       map->opts->fqname,
                       sample->hash) == NULL) {
        flb_sds_destroy(key);
        return NULL;
    }

    return key;
}

static struct flb_cumulative_to_delta_series *series_state_create()
{
    struct flb_cumulative_to_delta_series *state;

    state = flb_calloc(1, sizeof(struct flb_cumulative_to_delta_series));
    if (state == NULL) {
        return NULL;
    }

    cfl_list_init(&state->_head);

    return state;
}

static int series_state_table_del(struct flb_cumulative_to_delta_ctx *context,
                                  struct flb_cumulative_to_delta_series *state)
{
    if (state->key == NULL) {
        return 0;
    }

    return flb_hash_table_del_ptr(context->series_table,
                                  state->key,
                                  cfl_sds_len(state->key),
                                  state);
}

static void series_state_destroy(struct flb_cumulative_to_delta_series *state)
{
    if (state == NULL) {
        return;
    }

    if (state->last_hist_buckets != NULL) {
        flb_free(state->last_hist_buckets);
    }

    if (state->key != NULL) {
        flb_sds_destroy(state->key);
    }

    if (state->_head.next != NULL && state->_head.prev != NULL) {
        cfl_list_del(&state->_head);
    }
    flb_free(state);
}

static struct flb_cumulative_to_delta_series *series_state_get(
    struct flb_cumulative_to_delta_ctx *context,
    struct cmt_map *map,
    struct cmt_metric *sample,
    int create_if_missing)
{
    int ret;
    flb_sds_t key;
    struct flb_cumulative_to_delta_series *state;

    key = build_series_key(map, sample);
    if (key == NULL) {
        return NULL;
    }

    state = flb_hash_table_get_ptr(context->series_table, key, cfl_sds_len(key));
    if (state != NULL || create_if_missing == FLB_FALSE) {
        flb_sds_destroy(key);
        return state;
    }

    state = series_state_create();
    if (state == NULL) {
        flb_sds_destroy(key);
        return NULL;
    }

    state->type = map->type;
    cfl_list_add(&state->_head, &context->series_list);

    ret = flb_hash_table_add(context->series_table, key, cfl_sds_len(key),
                             state, 0);
    if (ret == -1) {
        flb_sds_destroy(key);
        series_state_destroy(state);
        return NULL;
    }

    state->key = key;

    return state;
}

static void series_state_gc(struct flb_cumulative_to_delta_ctx *context,
                            uint64_t now)
{
    struct cfl_list *tmp;
    struct cfl_list *head;
    struct flb_cumulative_to_delta_series *state;

    cfl_list_foreach_safe(head, tmp, &context->series_list) {
        state = cfl_list_entry(head, struct flb_cumulative_to_delta_series, _head);

        if ((now - state->last_update_timestamp) > context->series_ttl) {
            series_state_table_del(context, state);
            series_state_destroy(state);
        }
    }
}

static void series_state_evict_if_needed(struct flb_cumulative_to_delta_ctx *context)
{
    struct flb_cumulative_to_delta_series *state;

    while (cfl_list_size(&context->series_list) > context->max_series) {
        if (cfl_list_is_empty(&context->series_list)) {
            break;
        }

        state = cfl_list_entry_first(&context->series_list,
                                     struct flb_cumulative_to_delta_series,
                                     _head);

        series_state_table_del(context, state);
        series_state_destroy(state);
    }
}

static int process_counter_sample(struct flb_cumulative_to_delta_ctx *context,
                                  struct cmt_counter *counter,
                                  struct cmt_metric *sample)
{
    int reset_detected;
    double delta;
    double current_value;
    uint64_t timestamp;
    struct flb_cumulative_to_delta_series *state;

    timestamp = cmt_metric_get_timestamp(sample);
    current_value = cmt_metric_get_value(sample);

    state = series_state_get(context, counter->map, sample, FLB_FALSE);
    if (state == NULL) {
        state = series_state_get(context, counter->map, sample, FLB_TRUE);
        if (state == NULL) {
            return -1;
        }

        if (series_state_update_counter(state, timestamp, current_value) != 0) {
            return -1;
        }

        if (should_drop_initial_sample(context, sample) == FLB_TRUE) {
            return FLB_C2D_DROP;
        }

        return FLB_C2D_KEEP;
    }

    if (timestamp <= state->last_timestamp) {
        return FLB_C2D_DROP;
    }

    reset_detected = FLB_FALSE;

    if (counter->allow_reset == FLB_FALSE &&
        current_value < state->last_counter_value) {
        reset_detected = FLB_TRUE;
    }

    if (reset_detected == FLB_TRUE) {
        if (series_state_update_counter(state, timestamp, current_value) != 0) {
            return -1;
        }

        if (context->drop_on_reset == FLB_TRUE) {
            return FLB_C2D_DROP;
        }
    }

    if (reset_detected == FLB_TRUE) {
        delta = current_value;
    }
    else {
        delta = current_value - state->last_counter_value;
    }

    cmt_metric_set(sample, timestamp, delta);

    if (series_state_update_counter(state, timestamp, current_value) != 0) {
        return -1;
    }

    return FLB_C2D_KEEP;
}

static int process_histogram_sample(struct flb_cumulative_to_delta_ctx *context,
                                    struct cmt_histogram *histogram,
                                    struct cmt_metric *sample)
{
    size_t bucket_index;
    int reset_detected;
    uint64_t bucket_delta;
    uint64_t count_delta;
    uint64_t current_count;
    uint64_t timestamp;
    double sum_delta;
    double current_sum;
    size_t bucket_count;
    uint64_t *cumulative_buckets_snapshot;
    struct flb_cumulative_to_delta_series *state;

    if (sample->hist_buckets == NULL) {
        return FLB_C2D_DROP;
    }

    timestamp = cmt_metric_get_timestamp(sample);
    current_count = cmt_metric_hist_get_count_value(sample);
    current_sum = cmt_metric_hist_get_sum_value(sample);
    bucket_count = histogram->buckets->count + 1;

    state = series_state_get(context, histogram->map, sample, FLB_FALSE);
    if (state == NULL) {
        state = series_state_get(context, histogram->map, sample, FLB_TRUE);
        if (state == NULL) {
            return -1;
        }

        if (series_state_update_histogram(state,
                                          timestamp,
                                          current_count,
                                          current_sum,
                                          bucket_count,
                                          sample->hist_buckets) != 0) {
            return -1;
        }

        if (should_drop_initial_sample(context, sample) == FLB_TRUE) {
            return FLB_C2D_DROP;
        }

        return FLB_C2D_KEEP;
    }

    if (timestamp <= state->last_timestamp) {
        return FLB_C2D_DROP;
    }

    reset_detected = FLB_FALSE;

    if (bucket_count != state->last_hist_bucket_count) {
        reset_detected = FLB_TRUE;
    }

    if (current_count < state->last_hist_count) {
        reset_detected = FLB_TRUE;
    }

    if (reset_detected == FLB_FALSE) {
        for (bucket_index = 0; bucket_index < bucket_count; bucket_index++) {
            if (sample->hist_buckets[bucket_index] <
                state->last_hist_buckets[bucket_index]) {
                reset_detected = FLB_TRUE;
                break;
            }
        }
    }

    if (reset_detected == FLB_TRUE && context->drop_on_reset == FLB_TRUE) {
        if (series_state_update_histogram(state,
                                          timestamp,
                                          current_count,
                                          current_sum,
                                          bucket_count,
                                          sample->hist_buckets) != 0) {
            return -1;
        }

        return FLB_C2D_DROP;
    }

    cumulative_buckets_snapshot = NULL;

    if (bucket_count > 0) {
        cumulative_buckets_snapshot = flb_calloc(bucket_count, sizeof(uint64_t));
        if (cumulative_buckets_snapshot == NULL) {
            return -1;
        }

        memcpy(cumulative_buckets_snapshot,
               sample->hist_buckets,
               sizeof(uint64_t) * bucket_count);
    }

    for (bucket_index = 0; bucket_index < bucket_count; bucket_index++) {
        if (reset_detected == FLB_TRUE) {
            bucket_delta = sample->hist_buckets[bucket_index];
        }
        else {
            bucket_delta = sample->hist_buckets[bucket_index] -
                           state->last_hist_buckets[bucket_index];
        }

        cmt_metric_hist_set(sample, timestamp, bucket_index, bucket_delta);
    }

    if (reset_detected == FLB_TRUE) {
        count_delta = current_count;
        sum_delta = current_sum;
    }
    else {
        count_delta = current_count - state->last_hist_count;
        sum_delta = current_sum - state->last_hist_sum;
    }

    cmt_metric_hist_count_set(sample, timestamp, count_delta);
    cmt_metric_hist_sum_set(sample, timestamp, sum_delta);

    if (series_state_update_histogram(state,
                                      timestamp,
                                      current_count,
                                      current_sum,
                                      bucket_count,
                                      cumulative_buckets_snapshot) != 0) {
        if (cumulative_buckets_snapshot != NULL) {
            flb_free(cumulative_buckets_snapshot);
        }
        return -1;
    }

    if (cumulative_buckets_snapshot != NULL) {
        flb_free(cumulative_buckets_snapshot);
    }

    return FLB_C2D_KEEP;
}

static int process_counter_map(struct flb_cumulative_to_delta_ctx *context,
                               struct cmt_counter *counter)
{
    int result;
    struct cfl_list *tmp;
    struct cfl_list *head;
    struct cmt_metric *sample;
    struct cmt_map *map;

    map = counter->map;

    if (counter->aggregation_type != CMT_AGGREGATION_TYPE_CUMULATIVE) {
        return 0;
    }

    /*
     * OTLP non-monotonic sums are decoded as counters with allow_reset=true.
     * This processor only converts monotonic cumulative sums to delta.
     */
    if (counter->allow_reset == FLB_TRUE) {
        return 0;
    }

    counter->aggregation_type = CMT_AGGREGATION_TYPE_DELTA;

    if (map->metric_static_set == FLB_TRUE) {
        result = process_counter_sample(context, counter, &map->metric);
        if (result == -1) {
            return -1;
        }
        if (result == FLB_C2D_DROP) {
            map->metric_static_set = FLB_FALSE;
        }
    }

    cfl_list_foreach_safe(head, tmp, &map->metrics) {
        sample = cfl_list_entry(head, struct cmt_metric, _head);

        result = process_counter_sample(context, counter, sample);
        if (result == -1) {
            return -1;
        }
        if (result == FLB_C2D_DROP) {
            cmt_map_metric_destroy(sample);
        }
    }

    return 0;
}

static int process_histogram_map(struct flb_cumulative_to_delta_ctx *context,
                                 struct cmt_histogram *histogram)
{
    int result;
    struct cfl_list *tmp;
    struct cfl_list *head;
    struct cmt_metric *sample;
    struct cmt_map *map;

    map = histogram->map;

    if (histogram->aggregation_type != CMT_AGGREGATION_TYPE_CUMULATIVE) {
        return 0;
    }

    histogram->aggregation_type = CMT_AGGREGATION_TYPE_DELTA;

    if (map->metric_static_set == FLB_TRUE) {
        result = process_histogram_sample(context, histogram, &map->metric);
        if (result == -1) {
            return -1;
        }
        if (result == FLB_C2D_DROP) {
            map->metric_static_set = FLB_FALSE;
        }
    }

    cfl_list_foreach_safe(head, tmp, &map->metrics) {
        sample = cfl_list_entry(head, struct cmt_metric, _head);

        result = process_histogram_sample(context, histogram, sample);
        if (result == -1) {
            return -1;
        }
        if (result == FLB_C2D_DROP) {
            cmt_map_metric_destroy(sample);
        }
    }

    return 0;
}

struct flb_cumulative_to_delta_ctx *flb_cumulative_to_delta_ctx_create(
    int initial_value_mode,
    int drop_on_reset,
    uint64_t processor_start_timestamp)
{
    struct flb_cumulative_to_delta_ctx *context;

    context = flb_calloc(1, sizeof(struct flb_cumulative_to_delta_ctx));
    if (context == NULL) {
        return NULL;
    }

    context->series_table = flb_hash_table_create(FLB_HASH_TABLE_EVICT_NONE,
                                                  FLB_C2D_SERIES_TABLE_SIZE,
                                                  0);
    if (context->series_table == NULL) {
        flb_free(context);
        return NULL;
    }

    cfl_list_init(&context->series_list);
    context->initial_value_mode = initial_value_mode;
    context->drop_on_reset = drop_on_reset;
    context->processor_start_timestamp = processor_start_timestamp;
    context->gc_interval = (uint64_t) FLB_C2D_GC_INTERVAL_SECONDS * 1000000000ULL;
    context->series_ttl = (uint64_t) FLB_C2D_SERIES_TTL_SECONDS * 1000000000ULL;
    context->max_series = FLB_C2D_MAX_SERIES;
    context->next_gc_timestamp = cfl_time_now() + context->gc_interval;

    return context;
}

void flb_cumulative_to_delta_ctx_destroy(
    struct flb_cumulative_to_delta_ctx *context)
{
    struct cfl_list *tmp;
    struct cfl_list *head;
    struct flb_cumulative_to_delta_series *state;

    if (context == NULL) {
        return;
    }

    cfl_list_foreach_safe(head, tmp, &context->series_list) {
        state = cfl_list_entry(head, struct flb_cumulative_to_delta_series, _head);
        series_state_destroy(state);
    }

    if (context->series_table != NULL) {
        flb_hash_table_destroy(context->series_table);
    }

    flb_free(context);
}

int flb_cumulative_to_delta_ctx_process(struct flb_cumulative_to_delta_ctx *context,
                                        struct cmt *metrics_context)
{
    int result;
    uint64_t now;
    struct cfl_list *head;
    struct cmt_counter *counter;
    struct cmt_histogram *histogram;

    now = cfl_time_now();

    if (now >= context->next_gc_timestamp) {
        series_state_gc(context, now);
        context->next_gc_timestamp = now + context->gc_interval;
    }

    cfl_list_foreach(head, &metrics_context->counters) {
        counter = cfl_list_entry(head, struct cmt_counter, _head);

        result = process_counter_map(context, counter);
        if (result != 0) {
            return -1;
        }
    }

    cfl_list_foreach(head, &metrics_context->histograms) {
        histogram = cfl_list_entry(head, struct cmt_histogram, _head);

        result = process_histogram_map(context, histogram);
        if (result != 0) {
            return -1;
        }
    }

    series_state_evict_if_needed(context);

    return 0;
}
