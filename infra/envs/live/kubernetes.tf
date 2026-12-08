# Just enough in-cluster setup for Argo CD to take over: a default gp3 StorageClass, the
# pipeline namespace with its config and secret, Argo CD itself and the root app.
# Everything else (Strimzi, KEDA, monitoring, the pipeline chart) comes from git.
data "aws_eks_cluster_auth" "this" {
  name = module.cluster.cluster_name
}

provider "kubernetes" {
  host                   = module.cluster.cluster_endpoint
  cluster_ca_certificate = base64decode(module.cluster.cluster_ca)
  token                  = data.aws_eks_cluster_auth.this.token
}

provider "helm" {
  kubernetes {
    host                   = module.cluster.cluster_endpoint
    cluster_ca_certificate = base64decode(module.cluster.cluster_ca)
    token                  = data.aws_eks_cluster_auth.this.token
  }
}

resource "kubernetes_storage_class_v1" "gp3" {
  metadata {
    name        = "gp3"
    annotations = { "storageclass.kubernetes.io/is-default-class" = "true" }
  }
  storage_provisioner    = "ebs.csi.aws.com"
  volume_binding_mode    = "WaitForFirstConsumer"
  allow_volume_expansion = true
  reclaim_policy         = "Delete"
  parameters             = { type = "gp3", encrypted = "true" }
}

resource "kubernetes_namespace_v1" "pipeline" {
  metadata {
    name   = "pipeline"
    labels = { "app.kubernetes.io/part-of" = "bus-tracker" }
  }
}

resource "kubernetes_secret_v1" "translink" {
  metadata {
    name      = "translink"
    namespace = kubernetes_namespace_v1.pipeline.metadata[0].name
  }
  data = { TRANSLINK_API_KEY = var.translink_api_key }
}

# Values the chart needs that only exist after apply (table names, image repo, region).
resource "kubernetes_config_map_v1" "aws" {
  metadata {
    name      = "aws-outputs"
    namespace = kubernetes_namespace_v1.pipeline.metadata[0].name
  }
  data = {
    AWS_REGION        = var.region
    TABLE_ARRIVALS    = module.data.arrivals_table
    TABLE_ROUTE_STATS = module.data.route_stats_table
    LAKE_URL          = "s3://${module.data.lake_bucket}/raw"
  }
}

resource "helm_release" "argocd" {
  name             = "argocd"
  namespace        = "argocd"
  create_namespace = true
  repository       = "https://argoproj.github.io/argo-helm"
  chart            = "argo-cd"
  version          = var.argocd_chart_version
  values = [yamlencode({
    configs = { params = { "server.insecure" = true } }
    dex     = { enabled = false }
  })]
  depends_on = [kubernetes_storage_class_v1.gp3]
}

# App of apps: one Application that points at deploy/argocd/apps in this repo.
resource "helm_release" "root_app" {
  name       = "root-app"
  namespace  = "argocd"
  repository = "https://argoproj.github.io/argo-helm"
  chart      = "argocd-apps"
  version    = var.argocd_apps_chart_version
  values = [yamlencode({
    applications = {
      root = {
        namespace = "argocd"
        project   = "default"
        source = {
          repoURL        = "https://github.com/${var.github_repo}.git"
          targetRevision = var.git_revision
          path           = "deploy/argocd/apps"
          directory      = { recurse = false }
        }
        destination = { server = "https://kubernetes.default.svc", namespace = "argocd" }
        syncPolicy = {
          automated   = { prune = true, selfHeal = true }
          syncOptions = ["CreateNamespace=true"]
        }
      }
      # The pipeline chart. Defined here rather than in git because the image repository
      # holds the account id; the image tag comes from values-live.yaml, which CI bumps.
      bus-tracker = {
        namespace   = "argocd"
        project     = "default"
        annotations = { "argocd.argoproj.io/sync-wave" = "2" }
        source = {
          repoURL        = "https://github.com/${var.github_repo}.git"
          targetRevision = var.git_revision
          path           = "charts/bus-tracker"
          helm = {
            valueFiles   = ["values-live.yaml"]
            valuesObject = { image = { repository = module.data.ecr_repository_url } }
          }
        }
        destination = { server = "https://kubernetes.default.svc", namespace = "pipeline" }
        syncPolicy = {
          automated = { prune = true, selfHeal = true }
          retry     = { limit = 10, backoff = { duration = "20s", factor = 2, maxDuration = "5m" } }
        }
      }
    }
  })]
  depends_on = [helm_release.argocd, kubernetes_config_map_v1.aws, kubernetes_secret_v1.translink]
}
