/*
 * Copyright © 2024 Clyso GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package handler

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/hibiken/asynq"
	mclient "github.com/minio/minio-go/v7"
	"github.com/rs/zerolog"

	"github.com/clyso/chorus/pkg/entity"
	"github.com/clyso/chorus/pkg/features"
	"github.com/clyso/chorus/pkg/log"
	"github.com/clyso/chorus/pkg/meta"
	"github.com/clyso/chorus/pkg/s3"
	"github.com/clyso/chorus/pkg/s3client"
	"github.com/clyso/chorus/pkg/tasks"
)

func (s *svc) HandleBucketVersioning(ctx context.Context, t *asynq.Task) error {
	var p tasks.BucketSyncVersioningPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("BucketSyncVersioningPayload Unmarshal failed: %w: %w", err, asynq.SkipRetry)
	}
	ctx = log.WithBucket(ctx, p.Bucket)
	logger := zerolog.Ctx(ctx)
	// acquire rate limits for source and destination storage before proceeding
	if err := s.rateLimit(ctx, p.ID.FromStorage(), s3.GetBucketVersioning); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.FromStorage()).Msg("rate limit error")
		return err
	}
	if err := s.rateLimit(ctx, p.ID.ToStorage(), s3.GetBucketVersioning, s3.PutBucketVersioning); err != nil {
		logger.Debug().Err(err).Str(log.Storage, p.ID.ToStorage()).Msg("rate limit error")
		return err
	}

	_, toBucket := p.ID.FromToBuckets(p.Bucket)

	fromClient, toClient, err := s.getClients(ctx, p.ID.User(), p.ID.FromStorage(), p.ID.ToStorage())
	if err != nil {
		return err
	}

	lock, err := s.bucketLocker.Lock(ctx, entity.NewBucketLockID(p.ID.ToStorage(), toBucket))
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	err = s.syncBucketVersioning(ctx, fromClient, toClient, p.ID, p.Bucket)
	if err != nil {
		return err
	}
	return nil
}

func (s *svc) syncBucketVersioning(ctx context.Context, fromClient, toClient s3client.Client, replID entity.UniversalReplicationID, bucket string) error {
	if !features.Versioning(ctx) {
		zerolog.Ctx(ctx).Info().Msg("Versioning feature is disabled: skip bucket versioning sync")
		return nil
	}
	fromBucket, toBucket := replID.FromToBuckets(bucket)
	versions, err := s.versionSvc.GetBucketVersioning(ctx, replID, fromBucket)
	if err != nil {
		return err
	}
	fromVer, toVer := versions.From, versions.To
	if fromVer == toVer && fromVer != 0 {
		zerolog.Ctx(ctx).Info().Msg("skip bucket versioning sync: already synced")
		return nil
	}

	versioningCfg, err := fromClient.S3().GetBucketVersioning(ctx, fromBucket)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("sync bucket versioning: get versioning err: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip bucket versioning sync due to get versioning err")
		return nil
	}

	// destination bucket name is equal to source bucket name unless toBucket param is set
	toBucketName := fromBucket
	if toBucket != "" {
		toBucketName = toBucket
	}

	err = toClient.S3().SetBucketVersioning(ctx, toBucketName, versioningCfg)
	if err != nil {
		if mclient.IsNetworkOrHostDown(err, true) {
			return fmt.Errorf("sync bucket versioning: set versioning err: %w", err)
		}
		zerolog.Ctx(ctx).Err(err).Msg("skip bucket versioning sync due to set versioning err")
		return nil
	}
	if fromVer != 0 {
		destination := meta.Destination{Storage: replID.ToStorage(), Bucket: toBucketName}
		return s.versionSvc.UpdateBucketVersioningIfGreater(ctx, replID, fromBucket, destination, fromVer)
	}
	return nil
}
