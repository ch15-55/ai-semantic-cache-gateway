package redis

import (
	"context"
	"fmt"
)

// appendNRangeOptions appends optional TS.NRANGE / TS.NREVRANGE arguments to args.
func appendNRangeOptions(
	args []interface{},
	keys []string,
	latest bool,
	filterByTS []int,
	filterByValue []float64,
	count int,
	align interface{},
	aggregators [][]Aggregator,
	bucketDuration int,
	bucketTimestamp interface{},
	empty bool,
) ([]interface{}, error) {
	if latest {
		args = append(args, "LATEST")
	}
	if len(filterByTS) > 0 {
		args = append(args, "FILTER_BY_TS")
		for _, ts := range filterByTS {
			args = append(args, ts)
		}
	}
	if len(filterByValue) > 0 {
		if len(filterByValue) != 2 {
			return args, fmt.Errorf("redis: FILTER_BY_VALUE requires exactly 2 elements [min, max], got %d", len(filterByValue))
		}
		args = append(args, "FILTER_BY_VALUE", filterByValue[0], filterByValue[1])
	}
	if count != 0 {
		args = append(args, "COUNT", count)
	}
	if align != nil {
		args = append(args, "ALIGN", align)
	}
	if len(aggregators) > 0 {
		aggParts, err := buildNRangeAggregationArgs(keys, aggregators)
		if err != nil {
			return args, err
		}
		args = append(args, "AGGREGATION")
		for _, a := range aggParts {
			args = append(args, a)
		}
		if bucketDuration != 0 {
			args = append(args, bucketDuration)
		}
		if bucketTimestamp != nil {
			args = append(args, "BUCKETTIMESTAMP", bucketTimestamp)
		}
		if empty {
			args = append(args, "EMPTY")
		}
	}
	return args, nil
}

// TSNRange - Queries multiple time-series keys and returns a pivot response in forward (ascending) order.
// For more information - https://redis.io/commands/ts.nrange/
func (c cmdable) TSNRange(ctx context.Context, keys []string, fromTimestamp interface{}, toTimestamp interface{}) *TSNRangePivotRowSliceCmd {
	args := make([]interface{}, 0, 3+len(keys))
	args = append(args, "TS.NRANGE", len(keys))
	for _, k := range keys {
		args = append(args, k)
	}
	args = append(args, fromTimestamp, toTimestamp)
	cmd := newTSNRangePivotRowSliceCmd(ctx, args...)
	cmd.SetFirstKeyPos(2)
	_ = c(ctx, cmd)
	return cmd
}

// TSNRangeWithArgs - Queries multiple time-series keys and returns a pivot response in forward (ascending) order with additional options.
// This function allows for specifying additional options such as:
// Latest, FilterByTS, FilterByValue, Count, Align, Aggregators, BucketDuration, BucketTimestamp and Empty.
// Aggregators must contain exactly one spec per key; each spec lists one or more aggregators
// for its key and is emitted as a single comma-joined wire token.
// For more information - https://redis.io/commands/ts.nrange/
func (c cmdable) TSNRangeWithArgs(ctx context.Context, keys []string, fromTimestamp interface{}, toTimestamp interface{}, options *TSNRangeOptions) *TSNRangePivotRowSliceCmd {
	args := make([]interface{}, 0, 3+len(keys))
	args = append(args, "TS.NRANGE", len(keys))
	for _, k := range keys {
		args = append(args, k)
	}
	args = append(args, fromTimestamp, toTimestamp)
	if options != nil {
		var err error
		args, err = appendNRangeOptions(args, keys,
			options.Latest, options.FilterByTS, options.FilterByValue,
			options.Count, options.Align, options.Aggregators,
			options.BucketDuration, options.BucketTimestamp, options.Empty)
		if err != nil {
			cmd := newTSNRangePivotRowSliceCmd(ctx, args...)
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd := newTSNRangePivotRowSliceCmd(ctx, args...)
	cmd.SetFirstKeyPos(2)
	_ = c(ctx, cmd)
	return cmd
}

// TSNRevRange - Queries multiple time-series keys and returns a pivot response in reverse (descending) order.
// For more information - https://redis.io/commands/ts.nrevrange/
func (c cmdable) TSNRevRange(ctx context.Context, keys []string, fromTimestamp interface{}, toTimestamp interface{}) *TSNRangePivotRowSliceCmd {
	args := make([]interface{}, 0, 3+len(keys))
	args = append(args, "TS.NREVRANGE", len(keys))
	for _, k := range keys {
		args = append(args, k)
	}
	args = append(args, fromTimestamp, toTimestamp)
	cmd := newTSNRangePivotRowSliceCmd(ctx, args...)
	cmd.SetFirstKeyPos(2)
	_ = c(ctx, cmd)
	return cmd
}

// TSNRevRangeWithArgs - Queries multiple time-series keys and returns a pivot response in reverse (descending) order with additional options.
// This function allows for specifying additional options such as:
// Latest, FilterByTS, FilterByValue, Count, Align, Aggregators, BucketDuration, BucketTimestamp and Empty.
// Aggregators must contain exactly one spec per key; each spec lists one or more aggregators
// for its key and is emitted as a single comma-joined wire token.
// For more information - https://redis.io/commands/ts.nrevrange/
func (c cmdable) TSNRevRangeWithArgs(ctx context.Context, keys []string, fromTimestamp interface{}, toTimestamp interface{}, options *TSNRevRangeOptions) *TSNRangePivotRowSliceCmd {
	args := make([]interface{}, 0, 3+len(keys))
	args = append(args, "TS.NREVRANGE", len(keys))
	for _, k := range keys {
		args = append(args, k)
	}
	args = append(args, fromTimestamp, toTimestamp)
	if options != nil {
		var err error
		args, err = appendNRangeOptions(args, keys,
			options.Latest, options.FilterByTS, options.FilterByValue,
			options.Count, options.Align, options.Aggregators,
			options.BucketDuration, options.BucketTimestamp, options.Empty)
		if err != nil {
			cmd := newTSNRangePivotRowSliceCmd(ctx, args...)
			cmd.SetErr(err)
			return cmd
		}
	}
	cmd := newTSNRangePivotRowSliceCmd(ctx, args...)
	cmd.SetFirstKeyPos(2)
	_ = c(ctx, cmd)
	return cmd
}
