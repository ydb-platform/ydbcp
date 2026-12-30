package backup

import (
	"context"
	"path"
	"strconv"
	"time"
	"ydbcp/internal/audit"
	"ydbcp/internal/auth"
	"ydbcp/internal/backup_operations"
	"ydbcp/internal/config"
	"ydbcp/internal/connectors/client"
	"ydbcp/internal/connectors/db"
	"ydbcp/internal/connectors/db/yql/queries"
	s3connector "ydbcp/internal/connectors/s3"
	"ydbcp/internal/metrics"
	"ydbcp/internal/server"
	"ydbcp/internal/types"
	"ydbcp/internal/util/helpers"
	"ydbcp/internal/util/log_keys"
	"ydbcp/internal/util/xlog"
	ap "ydbcp/pkg/plugins/auth"
	kp "ydbcp/pkg/plugins/kms"
	sp "ydbcp/pkg/plugins/scheme"

	"github.com/jonboulle/clockwork"
	pb "github.com/ydb-platform/ydbcp/pkg/proto/ydbcp/v1alpha1"
	"google.golang.org/protobuf/proto"

	table_types "github.com/ydb-platform/ydb-go-sdk/v3/table/types"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type BackupService struct {
	pb.UnimplementedBackupServiceServer
	driver                 db.DBConnector
	clientConn             client.ClientConnector
	s3Connector            s3connector.S3Connector
	s3                     config.S3Config
	auth                   ap.AuthProvider
	kms                    kp.KmsProvider
	scheme                 sp.SchemeProvider
	allowedEndpointDomains []string
	allowInsecureEndpoint  bool
	clock                  clockwork.Clock
	featureFlags           config.FeatureFlagsConfig
}

func (s *BackupService) backupCatalogQuery(options ...queries.ReadTableQueryOption) queries.ReadTableQuery {
	source := queries.WithTableName("Backups")
	if s.featureFlags.EnableCrossRegionRestore {
		source = queries.WithRawQuery(queries.BackupCatalogQuery)
	}
	return queries.NewReadTableQuery(append([]queries.ReadTableQueryOption{source}, options...)...)
}

func (s *BackupService) IncApiCallsCounter(methodName string, code codes.Code) {
	metrics.GlobalMetricsRegistry.IncApiCallsCounter("BackupService", methodName, code.String())
}

func (s *BackupService) GetBackup(ctx context.Context, request *pb.GetBackupRequest) (_ *pb.Backup, responseErr error) {
	const methodName string = "GetBackup"
	xlog.Debug(ctx, methodName, zap.String(log_keys.Request, request.String()))
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, request.Id))
	backupID, err := types.ParseObjectID(request.GetId())
	if err != nil {
		xlog.Error(ctx, "failed to parse BackupID", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.InvalidArgument)
		return nil, status.Error(codes.InvalidArgument, "failed to parse BackupID")
	}
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, backupID))
	backups, err := s.driver.SelectBackups(
		ctx, s.backupCatalogQuery(
			queries.WithQueryFilters(
				queries.QueryFilter{
					Field:  "id",
					Values: []table_types.Value{table_types.StringValueFromString(backupID)},
				},
			),
		),
	)
	if err != nil {
		xlog.Error(ctx, "can't select backups", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't select backups")
	}
	if len(backups) == 0 {
		xlog.Error(ctx, "backup not found")
		s.IncApiCallsCounter(methodName, codes.NotFound)
		return nil, status.Error(codes.NotFound, "backup not found") // TODO: Permission denied?
	}
	if len(backups) > 1 {
		xlog.Error(ctx, "backup catalog integrity error")
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "backup catalog integrity error")
	}
	backup := backups[0]
	ctx = backup.SetLogFields(ctx)
	// TODO: Need to check access to backup resource by backupID
	audit.SetAuditFieldsForRequest(
		ctx, &audit.AuditFields{ContainerID: backup.ContainerID, Database: backup.DatabaseName},
	)
	subject, err := auth.CheckAuth(ctx, s.auth, auth.PermissionBackupGet, backup.ContainerID, "")
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	ctx = xlog.With(ctx, zap.String(log_keys.Subject, subject))

	xlog.Debug(ctx, methodName, zap.String(log_keys.Backup, backup.String()))
	s.IncApiCallsCounter(methodName, codes.OK)
	return backup.Proto(), nil
}

func (s *BackupService) MakeBackup(ctx context.Context, req *pb.MakeBackupRequest) (
	_ *pb.Operation, responseErr error,
) {
	const methodName string = "MakeBackup"
	xlog.Debug(ctx, methodName, zap.String(log_keys.Request, req.String()))

	ctx = xlog.With(ctx, zap.String(log_keys.ContainerID, req.ContainerId))
	audit.SetAuditFieldsForRequest(
		ctx, &audit.AuditFields{ContainerID: req.ContainerId, Database: req.DatabaseName},
	)

	subject, err := auth.CheckAuth(ctx, s.auth, auth.PermissionBackupCreate, req.ContainerId, "")
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	ctx = xlog.With(ctx, zap.String(log_keys.Subject, subject))
	now := timestamppb.Now()

	if len(req.RootPath) > 0 && !s.featureFlags.EnableNewPathsFormat {
		s.IncApiCallsCounter(methodName, codes.Unimplemented)
		return nil, status.Error(codes.Unimplemented, "backup root path is not supported yet")
	}

	var encryptionSettings *pb.EncryptionSettings
	if req.EncryptionSettings != nil {
		if !s.featureFlags.EnableBackupsEncryption {
			s.IncApiCallsCounter(methodName, codes.Unimplemented)
			return nil, status.Error(codes.Unimplemented, "backup encryption is not supported yet")
		}

		if req.EncryptionSettings.GetKeyEncryptionKey() == nil {
			s.IncApiCallsCounter(methodName, codes.InvalidArgument)
			return nil, status.Error(codes.InvalidArgument, "encryption key is required")
		}

		encryptionSettings = proto.Clone(req.EncryptionSettings).(*pb.EncryptionSettings)
	}

	tbwr := &types.TakeBackupWithRetryOperation{
		TakeBackupOperation: types.TakeBackupOperation{
			ID:          types.GenerateObjectID(),
			ContainerID: req.ContainerId,
			State:       types.OperationStateRunning,
			YdbConnectionParams: types.YdbConnectionParams{
				Endpoint:     req.DatabaseEndpoint,
				DatabaseName: req.DatabaseName,
			},
			RootPath:             req.RootPath,
			SourcePaths:          req.SourcePaths,
			SourcePathsToExclude: req.SourcePathsToExclude,
			Audit: &pb.AuditInfo{
				Creator:   subject,
				CreatedAt: now,
			},
			UpdatedAt:          now,
			EncryptionSettings: encryptionSettings,
		},
		Retries: 0,
		RetryConfig: &pb.RetryConfig{
			Retries: &pb.RetryConfig_Count{Count: 3},
		},
	}
	if d := req.Ttl.AsDuration(); req.Ttl != nil {
		tbwr.Ttl = &d
	}
	ctx = tbwr.SetLogFields(ctx)

	err = backup_operations.OpenConnAndValidateSourcePaths(
		ctx, backup_operations.FromTBWROperation(tbwr), s.clientConn, s.featureFlags,
	)
	if err != nil {
		grpcError := backup_operations.ErrToStatus(err)
		s.IncApiCallsCounter(methodName, status.Code(grpcError))
		return nil, grpcError
	}

	err = s.driver.ExecuteUpsert(
		ctx, queries.NewWriteTableQuery().WithCreateOperation(tbwr),
	)
	if err != nil {
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, err.Error())
	}
	xlog.Debug(ctx, methodName, zap.String(log_keys.Operation, types.OperationToString(tbwr)))
	s.IncApiCallsCounter(methodName, codes.OK)
	return tbwr.Proto(), nil
}

func (s *BackupService) DeleteBackup(ctx context.Context, req *pb.DeleteBackupRequest) (
	_ *pb.Operation, responseErr error,
) {
	const methodName string = "DeleteBackup"
	xlog.Debug(ctx, methodName, zap.String(log_keys.Request, req.String()))
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, req.BackupId))

	backupID, err := types.ParseObjectID(req.BackupId)
	if err != nil {
		xlog.Error(ctx, "failed to parse BackupID", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.InvalidArgument)
		return nil, status.Error(codes.InvalidArgument, "failed to parse BackupID")
	}
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, backupID))

	backups, err := s.driver.SelectBackups(
		ctx, queries.NewReadTableQuery(
			queries.WithTableName("Backups"),
			queries.WithQueryFilters(
				queries.QueryFilter{
					Field:  "id",
					Values: []table_types.Value{table_types.StringValueFromString(backupID)},
				},
			),
		),
	)

	if err != nil {
		xlog.Error(ctx, "can't select backups", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't select backups")
	}

	if len(backups) == 0 {
		xlog.Error(ctx, "backup not found")
		s.IncApiCallsCounter(methodName, codes.NotFound)
		return nil, status.Error(codes.NotFound, "backup not found") // TODO: Permission Denied?
	}

	backup := backups[0]
	ctx = backup.SetLogFields(ctx)

	audit.SetAuditFieldsForRequest(
		ctx, &audit.AuditFields{ContainerID: backup.ContainerID, Database: backup.DatabaseName},
	)

	subject, err := auth.CheckAuth(ctx, s.auth, auth.PermissionBackupCreate, backup.ContainerID, "")
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	ctx = xlog.With(ctx, zap.String(log_keys.Subject, subject))

	if !backup.CanBeDeleted() {
		xlog.Error(ctx, "backup can't be deleted", zap.String(log_keys.BackupStatus, backup.Status))
		s.IncApiCallsCounter(methodName, codes.FailedPrecondition)
		return nil, status.Errorf(codes.FailedPrecondition, "backup can't be deleted, status %s", backup.Status)
	}

	now := timestamppb.Now()
	op := &types.DeleteBackupOperation{
		ID:          types.GenerateObjectID(),
		ContainerID: backup.ContainerID,
		BackupID:    req.GetBackupId(),
		State:       types.OperationStatePending,
		YdbConnectionParams: types.YdbConnectionParams{
			DatabaseName: backup.DatabaseName,
			Endpoint:     backup.DatabaseEndpoint,
		},
		Audit: &pb.AuditInfo{
			CreatedAt: now,
			Creator:   subject,
		},
		PathPrefix: backup.S3PathPrefix,
		UpdatedAt:  now,
	}

	ctx = op.SetLogFields(ctx)

	backup.Status = types.BackupStateDeleting
	err = s.driver.ExecuteUpsert(
		ctx, queries.NewWriteTableQuery().WithCreateOperation(op).WithUpdateBackup(*backup),
	)
	if err != nil {
		xlog.Error(ctx, "can't create operation", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't create operation")
	}

	xlog.Debug(ctx, methodName, zap.String(log_keys.Operation, types.OperationToString(op)))
	s.IncApiCallsCounter(methodName, codes.OK)
	return op.Proto(), nil
}

func (s *BackupService) MakeRestore(ctx context.Context, req *pb.MakeRestoreRequest) (
	operationPb *pb.Operation, responseErr error,
) {
	const methodName string = "MakeRestore"
	xlog.Debug(ctx, methodName, zap.String(log_keys.Request, req.String()))
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, req.BackupId))

	backupID, err := types.ParseObjectID(req.BackupId)
	if err != nil {
		xlog.Error(ctx, "failed to parse BackupID", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.InvalidArgument)
		return nil, status.Error(codes.InvalidArgument, "failed to parse BackupID")
	}
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, backupID))

	backups, err := s.driver.SelectBackups(
		ctx, s.backupCatalogQuery(
			queries.WithQueryFilters(
				queries.QueryFilter{
					Field:  "id",
					Values: []table_types.Value{table_types.StringValueFromString(backupID)},
				},
			),
		),
	)
	if err != nil {
		xlog.Error(ctx, "can't select backups", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't select backups")
	}
	if len(backups) == 0 {
		xlog.Error(ctx, "backup not found")
		s.IncApiCallsCounter(methodName, codes.NotFound)
		return nil, status.Error(codes.NotFound, "backup not found") // TODO: Permission denied?
	}
	if len(backups) > 1 {
		xlog.Error(ctx, "backup catalog integrity error")
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "backup catalog integrity error")
	}
	backup := backups[0]
	ctx = backup.SetLogFields(ctx)
	containerID, err := s.scheme.GetDatabaseContainerID(ctx, req.DatabaseName)
	if err != nil {
		xlog.Error(ctx, "can't resolve database container ID", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't resolve database container ID")
	}
	if containerID == "" {
		// The dummy provider leaves container selection to the caller.
		containerID = req.ContainerId
	}
	audit.SetAuditFieldsForRequest(
		ctx, &audit.AuditFields{ContainerID: containerID, Database: req.DatabaseName},
	)
	subject, err := auth.CheckAuth(
		ctx, s.auth, auth.PermissionBackupRestore, containerID, "",
	)
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	if backup.ContainerID != containerID {
		_, err = auth.CheckAuth(
			ctx, s.auth, auth.PermissionBackupGet, backup.ContainerID, "",
		) // TODO: check access to backup as resource
		if err != nil {
			s.IncApiCallsCounter(methodName, status.Code(err))
			return nil, err
		}
	}
	ctx = xlog.With(ctx, zap.String(log_keys.Subject, subject))

	if !backup_operations.IsAllowedEndpoint(req.DatabaseEndpoint, s.allowedEndpointDomains, s.allowInsecureEndpoint) {
		xlog.Error(
			ctx,
			"endpoint of database is invalid or not allowed",
			zap.String(log_keys.DatabaseEndpoint, req.DatabaseEndpoint),
		)
		s.IncApiCallsCounter(methodName, codes.InvalidArgument)
		return nil, status.Errorf(
			codes.InvalidArgument, "endpoint of database is invalid or not allowed, endpoint %s", req.DatabaseEndpoint,
		)
	}

	if backup.Status != types.BackupStateAvailable {
		xlog.Error(ctx, "backup is not available", zap.String(log_keys.BackupStatus, backup.Status))
		s.IncApiCallsCounter(methodName, codes.FailedPrecondition)
		return nil, status.Errorf(codes.FailedPrecondition, "backup is not available, status %s", backup.Status)
	}

	if backup.Empty() {
		xlog.Info(ctx, "called restore for empty backup")
		s.IncApiCallsCounter(methodName, codes.FailedPrecondition)
		return nil, status.Errorf(codes.FailedPrecondition, "backup is empty, status %s", backup.Status)
	}

	clientConnectionParams := types.YdbConnectionParams{
		Endpoint:     req.DatabaseEndpoint,
		DatabaseName: req.DatabaseName,
	}
	dsn := types.MakeYdbConnectionString(clientConnectionParams)
	clientDriver, err := helpers.GetClientDbAccess(ctx, s.clientConn, clientConnectionParams)
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	ctx = xlog.With(ctx, zap.String(log_keys.ClientDSN, dsn))
	defer func() {
		err := s.clientConn.Close(ctx, clientDriver)
		if err != nil {
			xlog.Error(ctx, "failed to close client driver", zap.Error(err))
		}
	}()

	s3Endpoint := s.s3.Endpoint
	s3Region := s.s3.Region
	s3Bucket := s.s3.Bucket
	if s.featureFlags.EnableCrossRegionRestore {
		s3Endpoint = backup.S3Endpoint
		s3Region = backup.S3Region
		s3Bucket = backup.S3Bucket
	}

	accessKey, err := s.s3.AccessKey()
	if err != nil {
		xlog.Error(ctx, "can't get S3AccessKey", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't get S3AccessKey")
	}
	secretKey, err := s.s3.SecretKey()
	if err != nil {
		xlog.Error(ctx, "can't get S3SecretKey", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't get S3SecretKey")
	}

	sourcePaths := make(map[string]bool, 0)
	for _, p := range req.SourcePaths {
		fullPath, ok := backup_operations.SafePathJoin(backup.S3PathPrefix, p)
		if !ok {
			xlog.Error(ctx, "incorrect source path", zap.String(log_keys.Path, p))
			s.IncApiCallsCounter(methodName, codes.InvalidArgument)
			return nil, status.Errorf(codes.InvalidArgument, "incorrect source path %s", p)
		}
		sourcePaths[fullPath] = true
	}

	s3Settings := types.ImportSettings{
		Endpoint:         s3Endpoint,
		Region:           s3Region,
		Bucket:           s3Bucket,
		AccessKey:        accessKey,
		SecretKey:        secretKey,
		Description:      "ydbcp restore", // TODO: write description
		NumberOfRetries:  10,              // TODO: get value from configuration
		BackupID:         backupID,
		BucketDbRoot:     backup.S3PathPrefix,
		SourcePaths:      sourcePaths,
		S3ForcePathStyle: s.s3.S3ForcePathStyle,
		DestinationPath:  req.GetDestinationPath(),
	}

	if backup.EncryptionSettings != nil {
		dekKey := path.Join(backup.S3PathPrefix, "dek.encrypted")
		encryptedDEK, err := s.s3Connector.GetObject(dekKey, s.s3.Bucket)
		if err != nil {
			xlog.Error(ctx, "can't read encrypted DEK from S3", zap.Error(err), zap.String(log_keys.DEKKey, dekKey))
			s.IncApiCallsCounter(methodName, codes.Internal)
			return nil, status.Errorf(codes.Internal, "can't read encrypted DEK from S3: %v", err)
		}

		decryptResp, err := s.kms.Decrypt(ctx, &kp.DecryptRequest{
			KeyID:      backup.EncryptionSettings.GetKmsKey().GetKeyId(),
			Ciphertext: encryptedDEK,
		})

		if err != nil {
			xlog.Error(ctx, "can't decrypt data encryption key", zap.Error(err))
			s.IncApiCallsCounter(methodName, codes.Internal)
			return nil, status.Error(codes.Internal, "can't decrypt data encryption key")
		}

		_, algorithm, _ := backup_operations.GetEncryptionParams(backup.EncryptionSettings)
		s3Settings.EncryptionAlgorithm = algorithm
		s3Settings.EncryptionKey = decryptResp.Plaintext
	}

	clientOperationID, err := s.clientConn.ImportFromS3(ctx, clientDriver, s3Settings, s.featureFlags)
	if err != nil {
		xlog.Error(ctx, "can't start import operation", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Unknown)
		return nil, status.Errorf(codes.Unknown, "can't start import operation: %v, dsn %s", err, dsn)
	}
	ctx = xlog.With(ctx, zap.String(log_keys.ClientOperationID, clientOperationID))
	xlog.Debug(ctx, "import operation started")

	now := timestamppb.Now()
	op := &types.RestoreBackupOperation{
		ContainerID: containerID,
		BackupId:    backupID,
		State:       types.OperationStateRunning,
		YdbConnectionParams: types.YdbConnectionParams{
			Endpoint:     req.GetDatabaseEndpoint(),
			DatabaseName: req.GetDatabaseName(),
		},
		YdbOperationId: clientOperationID,
		Audit: &pb.AuditInfo{
			CreatedAt: now,
			Creator:   subject,
		},
		SourcePaths:     req.GetSourcePaths(),
		DestinationPath: req.GetDestinationPath(),
		UpdatedAt:       now,
	}

	operationID, err := s.driver.CreateOperation(ctx, op)
	if err != nil {
		xlog.Error(ctx, "can't create operation", zap.String(log_keys.Operation, types.OperationToString(op)), zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't create operation")
	}
	op.ID = operationID
	ctx = op.SetLogFields(ctx)

	xlog.Debug(ctx, methodName, zap.String(log_keys.Operation, types.OperationToString(op)))
	s.IncApiCallsCounter(methodName, codes.OK)
	return op.Proto(), nil
}

func (s *BackupService) ListBackups(ctx context.Context, request *pb.ListBackupsRequest) (
	_ *pb.ListBackupsResponse, responseErr error,
) {
	const methodName string = "ListBackups"
	xlog.Debug(ctx, methodName, zap.String(log_keys.Request, request.String()))
	ctx = xlog.With(ctx, zap.String(log_keys.ContainerID, request.ContainerId))
	subject, err := auth.CheckAuth(ctx, s.auth, auth.PermissionBackupList, request.ContainerId, "")
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	ctx = xlog.With(ctx, zap.String(log_keys.Subject, subject))

	queryFilters := make([]queries.QueryFilter, 0)
	//TODO: forbid empty containerId
	if request.GetContainerId() != "" {
		audit.SetAuditFieldsForRequest(
			ctx, &audit.AuditFields{ContainerID: request.GetContainerId(), Database: "{none}"},
		)

		queryFilters = append(
			queryFilters, queries.QueryFilter{
				Field: "container_id",
				Values: []table_types.Value{
					table_types.StringValueFromString(request.ContainerId),
				},
			},
		)
	}
	if request.GetDatabaseNameMask() != "" {
		queryFilters = append(
			queryFilters, queries.QueryFilter{
				Field: "database",
				Values: []table_types.Value{
					table_types.StringValueFromString(request.DatabaseNameMask),
				},
				IsLike: true,
			},
		)
	}
	if len(request.DisplayStatus) > 0 {
		var displayStatuses []table_types.Value
		for _, backupStatus := range request.DisplayStatus {
			displayStatuses = append(
				displayStatuses,
				table_types.StringValueFromString(backupStatus.String()),
			)
		}
		queryFilters = append(
			queryFilters, queries.QueryFilter{
				Field:  "status",
				Values: displayStatuses,
			},
		)
	}
	if request.GetCreatedAt() != nil {
		if request.GetCreatedAt().GetFrom() != nil {
			queryFilters = append(queryFilters, queries.QueryFilter{
				Field:    "created_at",
				Operator: ">=",
				Values: []table_types.Value{
					table_types.TimestampValueFromTime(request.GetCreatedAt().GetFrom().AsTime()),
				},
			})
		}
		if request.GetCreatedAt().GetTo() != nil {
			queryFilters = append(queryFilters, queries.QueryFilter{
				Field:    "created_at",
				Operator: "<=",
				Values: []table_types.Value{
					table_types.TimestampValueFromTime(request.GetCreatedAt().GetTo().AsTime()),
				},
			})
		}
	}
	pageSpec, err := queries.NewPageSpec(request.GetPageSize(), request.GetPageToken())
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	orderSpec, err := queries.NewOrderSpec(request.GetOrder())
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}

	backups, err := s.driver.SelectBackups(
		ctx, s.backupCatalogQuery(
			queries.WithQueryFilters(queryFilters...),
			queries.WithOrderBy(*orderSpec),
			queries.WithPageSpec(*pageSpec),
		),
	)
	if err != nil {
		xlog.Error(ctx, "error getting backups", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "error getting backups")
	}
	pbBackups := make([]*pb.Backup, 0, len(backups))
	for _, backup := range backups {
		pbBackups = append(pbBackups, backup.Proto())
	}
	res := &pb.ListBackupsResponse{
		Backups: pbBackups,
	}
	if uint64(len(pbBackups)) == pageSpec.Limit {
		res.NextPageToken = strconv.FormatUint(pageSpec.Offset+pageSpec.Limit, 10)
	}
	s.IncApiCallsCounter(methodName, codes.OK)
	return res, nil
}

func (s *BackupService) UpdateBackupTtl(ctx context.Context, request *pb.UpdateBackupTtlRequest) (
	_ *pb.Backup, responseErr error,
) {
	const methodName string = "UpdateBackupTtl"
	xlog.Debug(ctx, methodName, zap.String(log_keys.Request, request.String()))
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, request.BackupId))
	backupID, err := types.ParseObjectID(request.GetBackupId())
	if err != nil {
		xlog.Error(ctx, "failed to parse BackupID", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.InvalidArgument)
		return nil, status.Error(codes.InvalidArgument, "failed to parse BackupID")
	}
	ctx = xlog.With(ctx, zap.String(log_keys.BackupID, backupID))
	backups, err := s.driver.SelectBackups(
		ctx, queries.NewReadTableQuery(
			queries.WithTableName("Backups"),
			queries.WithQueryFilters(
				queries.QueryFilter{
					Field:  "id",
					Values: []table_types.Value{table_types.StringValueFromString(backupID)},
				},
			),
		),
	)
	if err != nil {
		xlog.Error(ctx, "can't select backups", zap.Error(err))
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, "can't select backups")
	}
	if len(backups) == 0 {
		xlog.Error(ctx, "backup not found")
		s.IncApiCallsCounter(methodName, codes.NotFound)
		return nil, status.Error(codes.NotFound, "backup not found") // TODO: Permission denied?
	}
	backup := backups[0]
	ctx = backup.SetLogFields(ctx)
	// TODO: Need to check access to backup resource by backupID
	audit.SetAuditFieldsForRequest(
		ctx, &audit.AuditFields{ContainerID: backup.ContainerID, Database: backup.DatabaseName},
	)
	subject, err := auth.CheckAuth(ctx, s.auth, auth.PermissionBackupCreate, backup.ContainerID, "")
	if err != nil {
		s.IncApiCallsCounter(methodName, status.Code(err))
		return nil, err
	}
	ctx = xlog.With(ctx, zap.String(log_keys.Subject, subject))

	if backup.Status != types.BackupStateAvailable {
		xlog.Error(ctx, "backup is not available", zap.String(log_keys.BackupStatus, backup.Status))
		s.IncApiCallsCounter(methodName, codes.FailedPrecondition)
		return nil, status.Errorf(codes.FailedPrecondition, "backup is not available, status %s", backup.Status)
	}

	var expireAt *time.Time = nil
	if request.Ttl != nil {
		expireAt = new(time.Time)
		*expireAt = s.clock.Now().Add(request.Ttl.AsDuration())
	}

	backup.ExpireAt = expireAt
	err = s.driver.ExecuteUpsert(
		ctx, queries.NewWriteTableQuery().WithUpdateBackup(*backup),
	)

	if err != nil {
		s.IncApiCallsCounter(methodName, codes.Internal)
		return nil, status.Error(codes.Internal, err.Error())
	}

	xlog.Debug(ctx, methodName, zap.Stringer(log_keys.Backup, backup))
	s.IncApiCallsCounter(methodName, codes.OK)
	return backup.Proto(), nil
}

func (s *BackupService) Register(server server.Server) {
	pb.RegisterBackupServiceServer(server.GRPCServer(), s)
}

func NewBackupService(
	driver db.DBConnector,
	clientConn client.ClientConnector,
	s3Connector s3connector.S3Connector,
	auth ap.AuthProvider,
	kms kp.KmsProvider,
	scheme sp.SchemeProvider,
	config config.Config,
) *BackupService {
	return &BackupService{
		driver:                 driver,
		clientConn:             clientConn,
		s3Connector:            s3Connector,
		s3:                     config.S3,
		auth:                   auth,
		kms:                    kms,
		scheme:                 scheme,
		allowedEndpointDomains: config.ClientConnection.AllowedEndpointDomains,
		allowInsecureEndpoint:  config.ClientConnection.AllowInsecureEndpoint,
		clock:                  clockwork.NewRealClock(),
		featureFlags:           config.FeatureFlags,
	}
}
