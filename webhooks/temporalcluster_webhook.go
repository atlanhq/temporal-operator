// Licensed to Alexandre VILAIN under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Alexandre VILAIN licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package webhooks

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"

	"github.com/alexandrevilain/temporal-operator/api/v1beta1"
	"github.com/alexandrevilain/temporal-operator/internal/discovery"
	"github.com/alexandrevilain/temporal-operator/pkg/version"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/primitives"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"k8s.io/utils/strings/slices"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// TemporalClusterWebhook provides endpoints to validate
// and set default fields values for TemporalCluster objects.
type TemporalClusterWebhook struct {
	AvailableAPIs *discovery.AvailableAPIs
}

func (w *TemporalClusterWebhook) getClusterFromRequest(obj runtime.Object) (*v1beta1.TemporalCluster, error) {
	cluster, ok := obj.(*v1beta1.TemporalCluster)
	if !ok {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("expected an TemporalCluster but got a %T", obj))
	}
	return cluster, nil
}

func (w *TemporalClusterWebhook) aggregateClusterErrors(cluster *v1beta1.TemporalCluster, errs field.ErrorList) error {
	if len(errs) == 0 {
		return nil
	}

	return apierrors.NewInvalid(
		cluster.GroupVersionKind().GroupKind(),
		cluster.GetName(),
		errs,
	)
}

// Default ensures empty fields have their default value.
func (w *TemporalClusterWebhook) Default(_ context.Context, obj runtime.Object) error {
	cluster, err := w.getClusterFromRequest(obj)
	if err != nil {
		return err
	}

	if cluster.Spec.Metrics.IsEnabled() {
		if cluster.Spec.Metrics.Prometheus != nil {
			// If the user has set the deprecated ListenAddress field and not the new ListenPort,
			// parse the listenAddress and set the listenPort.
			if cluster.Spec.Metrics.Prometheus.ListenAddress != "" && cluster.Spec.Metrics.Prometheus.ListenPort == nil {
				_, port, err := net.SplitHostPort(cluster.Spec.Metrics.Prometheus.ListenAddress)
				if err != nil {
					return fmt.Errorf("can't parse prometheus spec.metrics.prometheus.listenAddress: %w", err)
				}
				portInt, err := strconv.ParseInt(port, 10, 32)
				if err != nil {
					return fmt.Errorf("can't parse prometheus spec.metrics.prometheus.listenAddress port: %w", err)
				}
				cluster.Spec.Metrics.Prometheus.ListenAddress = "" // Empty the listen address
				cluster.Spec.Metrics.Prometheus.ListenPort = ptr.To(int32(portInt))
			}
		}
	}

	// Finish by setting default values
	cluster.Default()

	return nil
}

func (w *TemporalClusterWebhook) validateCluster(cluster *v1beta1.TemporalCluster) (admission.Warnings, field.ErrorList) {
	var warns admission.Warnings
	var errs field.ErrorList

	// If mTLS is enabled using cert-manager, but cert-manager support is disabled on the controller
	// it can't process the request, return the error.
	if cluster.MTLSWithCertManagerEnabled() && !w.AvailableAPIs.CertManager {
		errs = append(errs,
			field.Invalid(
				field.NewPath("spec", "mTLS", "provider"),
				cluster.Spec.MTLS.Provider,
				"Can't use cert-manager as mTLS provider as it's not available in the cluster",
			),
		)
	}

	mTLSWarnings, mTLSErrors := cluster.Spec.MTLS.Validate()
	warns = append(warns, mTLSWarnings...)
	errs = append(errs, mTLSErrors...)

	// Validate that the cluster version is a supported one.
	err := cluster.Spec.Version.Validate()
	if err != nil {
		errs = append(errs,
			field.Forbidden(
				field.NewPath("spec", "version"),
				fmt.Sprintf("Unsupported temporal version (supported: %s)", version.SupportedVersionsRange.String()),
			),
		)
	}

	permissionsRegexSet := cluster.Spec.Authorization != nil && cluster.Spec.Authorization.PermissionsRegex != ""
	if permissionsRegexSet {
		errs = append(errs, validatePermissionsRegex(cluster)...)
	}

	if cluster.Spec.Authorization != nil && cluster.Spec.Authorization.Audience != "" {
		errs = append(errs, validateAudience(cluster)...)
	}

	frontendWithoutClientAuth := cluster.MTLSWithCertManagerEnabled() && cluster.Spec.MTLS.FrontendEnabled() &&
		!cluster.Spec.MTLS.Frontend.ClientAuthRequired()
	if permissionsRegexSet || (frontendWithoutClientAuth && cluster.Spec.MTLS.Frontend.AuthorizerRequired()) {
		errs = append(errs, validateDefaultAuthorization(cluster.Spec.Authorization)...)
	}
	if frontendWithoutClientAuth && !cluster.Spec.MTLS.Frontend.AuthorizerRequired() {
		warns = append(warns,
			"spec.mTLS.frontend.requireAuthorizer is false: unless spec.authorization sets the default authorizer and claim mapper, every caller is system admin. Remove requireAuthorizer once it does.",
		)
	}

	// Ensure ElasticSearch v6 is not used with cluster >= 1.18.0
	if cluster.Spec.Version.GreaterOrEqual(version.V1_18_0) &&
		cluster.Spec.Persistence.AdvancedVisibilityStore != nil &&
		cluster.Spec.Persistence.AdvancedVisibilityStore.Elasticsearch != nil &&
		cluster.Spec.Persistence.AdvancedVisibilityStore.Elasticsearch.Version == "v6" {
		errs = append(errs,
			field.Forbidden(
				field.NewPath("spec", "persistence", "advancedVisibilityStore", "elasticsearch", "version"),
				"temporal cluster version >= 1.18.0 doesn't support ElasticSearch v6",
			),
		)
	}

	// Ensure dynamicconfig is valid.
	if cluster.Spec.DynamicConfig != nil {
		for key, constrainedValues := range cluster.Spec.DynamicConfig.Values {
			for i, constrainedValue := range constrainedValues {
				c := constrainedValue.Constraints
				if c.TaskQueueType != "" {
					if _, ok := enumspb.TaskQueueType_value[c.TaskQueueType]; !ok {
						supportedValues := []string{}
						for k, v := range enumspb.TaskQueueType_name {
							if k == 0 {
								continue
							}
							supportedValues = append(supportedValues, v)
						}
						errs = append(errs,
							field.NotSupported(
								field.NewPath("spec", "dynamicConfig", "values", key, fmt.Sprintf("[%d]", i), "constraints", "taskQueueType"),
								c.TaskQueueType,
								supportedValues,
							),
						)
					}
				}

				if c.TaskType != "" {
					if _, ok := enumsspb.TaskType_value[c.TaskType]; !ok {
						supportedValues := []string{}
						for k, v := range enumsspb.TaskType_name {
							if k == 0 {
								continue
							}
							supportedValues = append(supportedValues, v)
						}
						errs = append(errs,
							field.NotSupported(
								field.NewPath("spec", "dynamicConfig", "values", key, fmt.Sprintf("[%d]", i), "constraints", ".taskType"),
								c.TaskType,
								supportedValues,
							),
						)
					}
				}
			}
		}
	}

	// validate archival
	if cluster.Spec.Archival.IsEnabled() {
		if cluster.Spec.Archival.Provider == nil || cluster.Spec.Archival.Provider.Kind() == v1beta1.UnknownArchivalProviderKind {
			errs = append(errs,
				field.Forbidden(
					field.NewPath("spec", "archival", "provider"),
					"Please provide an archival provider or disable cluster archival",
				),
			)
		}

		if cluster.Spec.Archival.Provider.Kind() == v1beta1.S3ArchivalProviderKind {
			if cluster.Spec.Archival.Provider.S3.RoleName == nil && cluster.Spec.Archival.Provider.S3.Credentials == nil {
				errs = append(errs,
					field.Forbidden(
						field.NewPath("spec", "archival", "provider", "s3"),
						"Please provide s3 role name if using EKS or s3 credentials for s3 provider (spec.archival.provider.s3.roleName or spec.archival.provider.s3.credentials)",
					),
				)
			}
		}
	}

	// Check that the user-specified version is not marked as broken.
	for _, version := range version.ForbiddenBrokenReleases {
		if cluster.Spec.Version.Equal(version.Version) {
			errs = append(errs,
				field.Forbidden(
					field.NewPath("spec", "version"),
					fmt.Sprintf("version %s is marked as broken by the operator, please upgrade to %s (if allowed)", cluster.Spec.Version.String(), cluster.Spec.Version.IncPatch().String()),
				),
			)
		}
	}

	// Validate user-specified intermediate versions for multi-hop upgrades.
	if cluster.Spec.VersionUpgrade != nil {
		var prevMinor uint64
		for i, vs := range cluster.Spec.VersionUpgrade.IntermediateVersions {
			v, err := version.NewVersionFromString(vs)
			if err != nil {
				errs = append(errs,
					field.Invalid(
						field.NewPath("spec", "versionUpgrade", "intermediateVersions", fmt.Sprintf("[%d]", i)),
						vs,
						fmt.Sprintf("invalid version: %s", err),
					),
				)
				continue
			}

			// Ensure intermediate version is not a known broken release.
			for _, broken := range version.ForbiddenBrokenReleases {
				if v.Equal(broken.Version) {
					errs = append(errs,
						field.Forbidden(
							field.NewPath("spec", "versionUpgrade", "intermediateVersions", fmt.Sprintf("[%d]", i)),
							fmt.Sprintf("version %s is marked as broken by the operator", vs),
						),
					)
				}
			}

			// Ensure intermediate version does not exceed the target version.
			if cluster.Spec.Version != nil && !cluster.Spec.Version.GreaterOrEqual(v) {
				errs = append(errs,
					field.Forbidden(
						field.NewPath("spec", "versionUpgrade", "intermediateVersions", fmt.Sprintf("[%d]", i)),
						fmt.Sprintf("intermediate version %s exceeds target version %s", vs, cluster.Spec.Version.String()),
					),
				)
			}

			// Ensure intermediate versions are in ascending order and don't skip minors.
			if i > 0 && prevMinor > 0 && v.Minor() > prevMinor+1 {
				errs = append(errs,
					field.Forbidden(
						field.NewPath("spec", "versionUpgrade", "intermediateVersions", fmt.Sprintf("[%d]", i)),
						fmt.Sprintf("intermediate versions skip minor version: gap from 1.%d.x to %s, add the missing intermediate version for 1.%d.x", prevMinor, vs, prevMinor+1),
					),
				)
			}

			prevMinor = v.Minor()
		}
	}

	// Check new features introduced in cluster version >= 1.20 are not enabled for older version.
	if !cluster.Spec.Version.GreaterOrEqual(version.V1_20_0) {
		// Ensure Internal Frontend is only enabled for cluster version >= 1.20
		if cluster.Spec.Services != nil && cluster.Spec.Services.InternalFrontend.IsEnabled() {
			errs = append(errs,
				field.Forbidden(
					field.NewPath("spec", "services", "internalFrontend", "enabled"),
					"temporal cluster version < 1.20.0 doesn't support internal frontend",
				),
			)
		}

		// Ensure mysql8 and postgres12 plugins are only used for cluster version >= 1.20
		newStores := []string{string(v1beta1.PostgresSQL12Datastore), string(v1beta1.MySQL8Datastore)}
		for name, store := range cluster.Spec.Persistence.GetDatastoresMap() {
			if store != nil && store.SQL != nil && slices.Contains(newStores, store.SQL.PluginName) {
				errs = append(errs,
					field.Forbidden(
						field.NewPath("spec", "persistence", name, "sql", "pluginName"),
						fmt.Sprintf("temporal cluster version < 1.20.0 doesn't support %s plugin name", store.SQL.PluginName),
					),
				)
			}
		}
	}

	// Check new features introduced in cluster version >= 1.21 are not enabled for older version.
	if !cluster.Spec.Version.GreaterOrEqual(version.V1_21_0) {
		if cluster.Spec.Persistence.SecondaryVisibilityStore != nil {
			errs = append(errs,
				field.Forbidden(
					field.NewPath("spec", "persistence", "secondaryVisibilityStore"),
					"temporal cluster version < 1.21.0 doesn't support secondary visibility store",
				),
			)
		}
	}

	// Check for visibility store depreciations introduced in >= 1.21, that will be removed in >=1.23
	if cluster.Spec.Version.GreaterOrEqual(version.V1_21_0) && cluster.Spec.Version.LessThan(version.V1_24_0) {
		if cluster.Spec.Persistence.AdvancedVisibilityStore != nil {
			warns = append(warns,
				"Starting from temporal >= 1.21 standard visibility becomes advanced visibility. Advanced visibility configuration is now moved to standard visibility. Please only use visibility datastore configuration. Advanced visibility store usage will be forbidden by the operator for clusters >= 1.23.",
			)

			if cluster.Spec.Persistence.AdvancedVisibilityStore.GetType() != v1beta1.ElasticsearchDatastore {
				errs = append(errs,
					field.Forbidden(
						field.NewPath("spec", "persistence", "advancedVisibilityStore"),
						"Temporal cluster version >= 1.21.0 only supports Elasticsearch as an advanced visibility store, use standard visibility store instead.",
					),
				)
			}
		}

		if cluster.Spec.Persistence.VisibilityStore != nil && cluster.Spec.Persistence.VisibilityStore.Cassandra != nil {
			warns = append(warns,
				"Support for Cassandra as a Visibility database is deprecated beginning with Temporal Server v1.21.",
			)
		}
	}

	// Check for >= 1.24.0 advanced visibility store deprecation.
	if cluster.Spec.Version.GreaterOrEqual(version.V1_24_0) {
		if cluster.Spec.Persistence.AdvancedVisibilityStore != nil {
			errs = append(errs, field.Forbidden(
				field.NewPath("spec", "persistence", "advancedVisibilityStore"),
				"Starting from temporal >= 1.24 standard visibility becomes advanced visibility. Advanced visibility configuration is now moved to standard visibility. Please only use visibility datastore configuration.",
			))
		}

		if cluster.Spec.Persistence.VisibilityStore != nil && cluster.Spec.Persistence.VisibilityStore.Cassandra != nil {
			errs = append(errs, field.Forbidden(
				field.NewPath("spec", "persistence", "visibilityStore", "cassandra"),
				"Support for Cassandra as a Visibility database has been removed with Temporal Server v1.24.",
			))
		}
	}

	// Check for per unit histogram boundaries if metrics is enabled
	if cluster.Spec.Metrics.IsEnabled() && cluster.Spec.Metrics.PerUnitHistogramBoundaries != nil {
		p := cluster.Spec.Metrics.PerUnitHistogramBoundaries
		for _, value := range p {
			for _, str := range value {
				_, err := strconv.ParseFloat(str, 64)
				if err != nil {
					errs = append(errs,
						field.Forbidden(
							field.NewPath("spec", "metrics", "perUnitHistogramBoundaries"),
							fmt.Sprintf("can't parse this strings value to float64: %s ", str),
						),
					)
				}
			}
		}
	}

	if cluster.Spec.Services != nil {
		overrides := cluster.Spec.Services.Overrides
		if overrides != nil && overrides.Deployment != nil && overrides.Deployment.Spec != nil && overrides.Deployment.JSONPatch != nil {
			errs = append(errs,
				field.Forbidden(
					field.NewPath("spec", "services", "overrides", "deployment", "jsonPatch"),
					"Can't set JSONPatch when Spec is set on Deployment override",
				),
			)
		}

		services := []primitives.ServiceName{
			primitives.FrontendService,
			primitives.HistoryService,
			primitives.MatchingService,
			primitives.WorkerService,
			primitives.InternalFrontendService,
		}

		for _, service := range services {
			spec, err := cluster.Spec.Services.GetServiceSpec(service)
			if err != nil {
				errs = append(errs,
					field.Invalid(
						field.NewPath("spec", "services", string(service)),
						string(service),
						fmt.Sprintf("Invalid service: %s", string(service)),
					),
				)
			}
			if spec != nil && spec.Overrides != nil && spec.Overrides.Deployment != nil && spec.Overrides.Deployment.Spec != nil && spec.Overrides.Deployment.JSONPatch != nil {
				errs = append(errs,
					field.Forbidden(
						field.NewPath("spec", "services", string(service), "overrides", "deployment", "jsonPatch"),
						"Can't set JSONPatch when Spec is set on Deployment override",
					),
				)
			}
		}
	}

	// Load-bearing services must run at least one replica. The public frontend may
	// be scaled to zero (to disable external access or defer to an autoscaler), but
	// history, matching, worker and the internal frontend are not optional. This
	// guards the relaxed CRD minimum (0), which otherwise applies to every service.
	if cluster.Spec.Services != nil {
		mustRunServices := []primitives.ServiceName{
			primitives.HistoryService,
			primitives.MatchingService,
			primitives.WorkerService,
		}
		for _, service := range mustRunServices {
			spec, err := cluster.Spec.Services.GetServiceSpec(service)
			if err != nil || spec == nil {
				continue
			}
			if spec.Replicas != nil && *spec.Replicas < 1 {
				errs = append(errs,
					field.Invalid(
						field.NewPath("spec", "services", string(service), "replicas"),
						*spec.Replicas,
						"replicas must be greater than or equal to 1 for this service",
					),
				)
			}
		}

		if cluster.Spec.Services.InternalFrontend.IsEnabled() &&
			cluster.Spec.Services.InternalFrontend.Replicas != nil &&
			*cluster.Spec.Services.InternalFrontend.Replicas < 1 {
			errs = append(errs,
				field.Invalid(
					field.NewPath("spec", "services", "internalFrontend", "replicas"),
					*cluster.Spec.Services.InternalFrontend.Replicas,
					"replicas must be greater than or equal to 1 when internal frontend is enabled",
				),
			)
		}
	}

	return warns, errs
}

// ValidateCreate ensures the user is creating a consistent temporal cluster.
func (w *TemporalClusterWebhook) ValidateCreate(_ context.Context, obj runtime.Object) (admission.Warnings, error) {
	cluster, err := w.getClusterFromRequest(obj)
	if err != nil {
		return nil, err
	}

	warns, errs := w.validateCluster(cluster)

	return warns, w.aggregateClusterErrors(cluster, errs)
}

// ValidateUpdate validates TemporalCluster updates.
// It mainly check for sequential version upgrades.
func (w *TemporalClusterWebhook) ValidateUpdate(_ context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	oldCluster, err := w.getClusterFromRequest(oldObj)
	if err != nil {
		return nil, err
	}

	newCluster, err := w.getClusterFromRequest(newObj)
	if err != nil {
		return nil, err
	}

	warns, errs := w.validateCluster(newCluster)

	// Prevent version downgrades. Multi-minor-version upgrades are allowed;
	// the controller handles them as sequential hop-by-hop upgrades internally.
	if newCluster.Spec.Version.LessThan(oldCluster.Spec.Version) {
		errs = append(errs,
			field.Forbidden(
				field.NewPath("spec", "version"),
				"Version downgrade is not allowed",
			),
		)
	}

	// Ensure user can't update the spec.numHistoryShards.
	// In a temporal cluster, the number of shards is set once and forever.
	if newCluster.Spec.NumHistoryShards != oldCluster.Spec.NumHistoryShards {
		errs = append(errs,
			field.Forbidden(
				field.NewPath("spec", "numHistoryShards"),
				"Number of history shards is immutable",
			),
		)
	}

	return warns, w.aggregateClusterErrors(newCluster, errs)
}

// ValidateDelete does nothing.
func (w *TemporalClusterWebhook) ValidateDelete(_ context.Context, _ runtime.Object) (admission.Warnings, error) {
	// No delete validation needed.
	return nil, nil
}

func (w *TemporalClusterWebhook) SetupWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr).
		For(&v1beta1.TemporalCluster{}).
		WithDefaulter(w).
		WithValidator(w).
		Complete()
}

// validatePermissionsRegex refuses a permissions regex the cluster would ignore or fail to start with.
func validatePermissionsRegex(cluster *v1beta1.TemporalCluster) field.ErrorList {
	path := field.NewPath("spec", "authorization", "permissionsRegex")
	regex := cluster.Spec.Authorization.PermissionsRegex
	if !cluster.Spec.Version.GreaterOrEqual(version.V1_29_0) {
		return field.ErrorList{field.Forbidden(path, "temporal cluster version < 1.29.0 doesn't support permissionsRegex")}
	}
	compiled, err := regexp.Compile(regex)
	if err != nil {
		return field.ErrorList{field.Invalid(path, regex, err.Error())}
	}
	var errs field.ErrorList
	for _, group := range []string{"namespace", "role"} {
		if compiled.SubexpIndex(group) < 0 {
			errs = append(errs, field.Invalid(path, regex, fmt.Sprintf("must contain the named group %q", group)))
		}
	}
	return errs
}

// validateAudience refuses an audience the cluster would ignore. Only the default claim mapper reads it,
// and it rejects a token for another audience whatever the authorizer.
func validateAudience(cluster *v1beta1.TemporalCluster) field.ErrorList {
	path := field.NewPath("spec", "authorization")
	var errs field.ErrorList
	if !cluster.Spec.Version.GreaterOrEqual(version.V1_29_0) {
		errs = append(errs, field.Forbidden(path.Child("audience"), "temporal cluster version < 1.29.0 doesn't support audience"))
	}
	if !strings.EqualFold(cluster.Spec.Authorization.ClaimMapper, "default") {
		errs = append(errs, field.Invalid(path.Child("claimMapper"), cluster.Spec.Authorization.ClaimMapper,
			`must be "default" when audience is set, otherwise the audience is ignored`))
	}
	return errs
}

// validateDefaultAuthorization refuses an authorization the frontend would not enforce: unless both the
// authorizer and the claim mapper are "default", Temporal lets every caller act as system admin.
func validateDefaultAuthorization(authorization *v1beta1.AuthorizationSpec) field.ErrorList {
	path := field.NewPath("spec", "authorization")
	if authorization == nil {
		return field.ErrorList{field.Required(path, "required when mTLS.frontend.requireClientAuth is false, otherwise every caller is system admin")}
	}
	const detail = `must be "default" when permissionsRegex is set or mTLS.frontend.requireClientAuth is false, otherwise every caller is system admin`
	var errs field.ErrorList
	if !strings.EqualFold(authorization.Authorizer, "default") {
		errs = append(errs, field.Invalid(path.Child("authorizer"), authorization.Authorizer, detail))
	}
	if !strings.EqualFold(authorization.ClaimMapper, "default") {
		errs = append(errs, field.Invalid(path.Child("claimMapper"), authorization.ClaimMapper, detail))
	}
	return errs
}
