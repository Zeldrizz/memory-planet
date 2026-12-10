package recoveryset

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/shards"
)

type RuntimeCatalogueInput struct {
	SourceCatalogue string `json:"source_catalogue"`
	PasswordFile    string `json:"password_file"`
}

type RuntimeCatalogueConfig struct {
	CAFile string                           `json:"ca_file"`
	Owners map[string]RuntimeCatalogueInput `json:"owners"`
}

type catalogueSecret struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Metadata   map[string]string `json:"metadata"`
	Type       string            `json:"type"`
	Data       map[string][]byte `json:"data"`
}

type RuntimeCatalogueBundle struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Items      []catalogueSecret `json:"items"`
}

// RuntimeCatalogues packages only application credentials scoped to the restored
// physical layout. It does not publish Kubernetes resources or grant access.
func (v Verified) RuntimeCatalogues(plan wire.ActivationPlan, confirmed map[string]wire.ActivationReceipt, cfg RuntimeCatalogueConfig) (RuntimeCatalogueBundle, error) {
	out := RuntimeCatalogueBundle{APIVersion: "v1", Kind: "List"}
	if err := v.checkActivationScope(plan); err != nil {
		return out, err
	}
	if err := plan.CheckReceipts(confirmed, "ENABLED"); err != nil {
		return out, err
	}
	if err := checkRuntimeTargets(plan, confirmed); err != nil {
		return out, err
	}
	ca, err := ReadPrivate(cfg.CAFile)
	if err != nil || len(ca) == 0 || !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return out, errors.New("private SQL CA file required")
	}

	primaries := make(map[string][]wire.ActivationShard)
	for _, primary := range plan.Layout.Primaries {
		primaries[primary.Owner] = append(primaries[primary.Owner], primary)
	}
	if len(cfg.Owners) != len(primaries) {
		return out, errors.New("runtime passwords and source catalogues required for all owners")
	}
	namespace := RecoveryClusterValues{SetID: plan.Stamp.SnapshotID}.Namespace()
	owners := make([]string, 0, len(primaries))
	for owner := range primaries {
		owners = append(owners, owner)
	}
	sort.Strings(owners)
	for _, owner := range owners {
		input := cfg.Owners[owner]
		source, err := ReadPrivate(input.SourceCatalogue)
		if err != nil {
			return out, fmt.Errorf("private source catalogue required for %s", owner)
		}
		catalog, err := shards.Parse(bytes.NewReader(source))
		if err != nil || catalog.Service() != owner || catalog.Epoch() != plan.Layout.SourceEpoch {
			return out, fmt.Errorf("invalid source catalogue for %s", owner)
		}
		if owner == "media" && (catalog.ControlShard() != plan.Layout.MediaControl.Shard || catalog.Version() != plan.Layout.MediaControl.MapVersion) {
			return out, errors.New("source Media control requires the verified shard and map version")
		}
		password, err := ReadPrivate(input.PasswordFile)
		if err != nil || !runtimePasswordValid(password) {
			return out, fmt.Errorf("private runtime password required for %s", owner)
		}
		secret, err := runtimeCatalogue(catalog, primaries[owner], plan.Stamp, namespace, password, ca)
		if err != nil {
			return out, fmt.Errorf("%s: %w", owner, err)
		}
		out.Items = append(out.Items, secret)
	}
	return out, nil
}

func checkRuntimeTargets(plan wire.ActivationPlan, confirmed map[string]wire.ActivationReceipt) error {
	namespace := RecoveryClusterValues{SetID: plan.Stamp.SnapshotID}.Namespace()
	for key, primary := range plan.Layout.Primaries {
		receipt := confirmed[key]
		if receipt.DatabaseName != restoredDatabaseName(primary.Owner, plan.Stamp.RestoreID) ||
			receipt.DatabaseHost != restoredDatabaseHost(primary.Shard, namespace, "rw") {
			return fmt.Errorf("%s: SQL did not confirm the prepared database and its recovery endpoint", key)
		}
	}
	return nil
}

func runtimePasswordValid(password []byte) bool {
	if len(password) < 16 || len(password) > 1024 {
		return false
	}
	for _, b := range password {
		if b < 0x21 || b > 0x7e {
			return false
		}
	}
	return true
}

func runtimeCatalogue(source *shards.Catalog, primaries []wire.ActivationShard, stamp wire.Stamp, namespace string, password, ca []byte) (catalogueSecret, error) {
	spec := shards.Spec{
		Format: 1, MapVersion: source.Version(), Service: source.Service(),
		RecoveryEpoch: stamp.Epoch, ControlShard: source.ControlShard(),
	}
	out := catalogueSecret{
		APIVersion: "v1", Kind: "Secret", Type: "Opaque",
		Metadata: map[string]string{"name": source.Service() + "-shards", "namespace": "memoryplanet-app"},
		Data:     map[string][]byte{"ca.crt": ca},
	}
	byID := make(map[string]wire.ActivationShard, len(primaries))
	for _, primary := range primaries {
		byID[primary.Shard] = primary
	}
	for _, endpoint := range source.Endpoints() {
		primary, ok := byID[endpoint.ID]
		if !ok {
			return catalogueSecret{}, errors.New("source catalogue contains a primary absent from activation")
		}
		for _, span := range primary.Buckets {
			for bucket := span.First; bucket <= span.Last; bucket++ {
				route, err := source.Bucket(bucket)
				if err != nil || route.ShardID != primary.Shard || route.Generation != span.Generation {
					return catalogueSecret{}, errors.New("source bucket route differs from activated placement")
				}
			}
			spec.Placements = append(spec.Placements, shards.Placement{
				First: span.First, Last: span.Last, ShardID: primary.Shard, Generation: span.Generation,
			})
		}
		name := endpoint.ID + ".dsn"
		spec.Shards = append(spec.Shards, shards.Endpoint{ID: endpoint.ID, DSNFile: name, ConnectionMode: shards.TransactionPool})
		host := restoredDatabaseHost(endpoint.ID, namespace, "pooler")
		dsn := url.URL{
			Scheme: "postgresql", Host: net.JoinHostPort(host, "5432"),
			User: url.UserPassword("mp_"+spec.Service+"_runtime", string(password)),
			Path: "/" + restoredDatabaseName(spec.Service, stamp.RestoreID),
			RawQuery: url.Values{
				"sslmode": {"verify-full"}, "sslrootcert": {"/run/shards/ca.crt"},
				"target_session_attrs": {"read-write"}, "channel_binding": {"require"},
			}.Encode(),
		}
		out.Data[name] = []byte(dsn.String())
	}
	if len(spec.Shards) != len(primaries) {
		return catalogueSecret{}, errors.New("source catalogue lacks a primary from activation")
	}
	sort.Slice(spec.Placements, func(i, j int) bool { return spec.Placements[i].First < spec.Placements[j].First })
	if _, err := shards.NewCatalog(spec); err != nil {
		return catalogueSecret{}, err
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return catalogueSecret{}, err
	}
	out.Data["catalog.json"] = encoded
	return out, nil
}
