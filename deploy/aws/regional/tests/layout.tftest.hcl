mock_provider "aws" {}
override_data {
  target = data.aws_vpc.regional
  values = { cidr_block = "10.80.0.0/16" }
}
override_data {
  target = data.aws_subnet.private["subnet-aaaaaaaa"]
  values = { availability_zone = "ap-northeast-1a" }
}
override_data {
  target = data.aws_subnet.private["subnet-bbbbbbbb"]
  values = { availability_zone = "ap-northeast-1c" }
}
variables {
  region                    = "ap-northeast-1"
  name                      = "core-regional-test"
  vpc_id                    = "vpc-aaaaaaaa"
  private_subnet_ids        = ["subnet-aaaaaaaa", "subnet-bbbbbbbb"]
  task_security_group_ids   = ["sg-aaaaaaaa"]
  alb_security_group_ids    = ["sg-bbbbbbbb"]
  dedicated_asg_arn         = "arn:aws:autoscaling:ap-northeast-1:000000000000:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/core-test"
  execution_role_arn        = "arn:aws:iam::000000000000:role/core-execution"
  task_role_arn             = "arn:aws:iam::000000000000:role/core-task"
  internal_token_secret_arn = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-token-test"
  pd_endpoints              = ["pd-a:2379", "pd-b:2379", "pd-c:2379"]
  s3_bucket                 = "core-test-regional"
  request_audit_bucket      = "core-test-audit"
  signer = {
    url                    = "https://signer.example.test/v1/sign"
    identity               = "https://example.test/"
    key_id                 = "regional-ed25519"
    public_key             = "test-public-key"
    ca_der                 = "test-ca"
    token_secret_arn       = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/core/signer-token"
    client_cert_secret_arn = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/core/signer-cert"
    client_key_secret_arn  = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/core/signer-key"
  }
  worker_image  = "example/worker@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  browser_image = "example/browser@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
}
run "reject_unverified_release" {
  command         = plan
  expect_failures = [aws_ecs_cluster.regional]
}
run "separate_stateless_services" {
  command = plan
  variables { release_verified = true }
  assert {
    condition     = length(aws_s3_bucket_lifecycle_configuration.content_retention) == 0
    error_message = "An omitted retention duration must leave bucket lifecycle ownership external."
  }
  assert {
    condition     = length(aws_ecs_service.worker) == 3 && alltrue([for svc in aws_ecs_service.worker : svc.desired_count == 2 && svc.availability_zone_rebalancing == "ENABLED"])
    error_message = "Each independent service defaults to two replicas with AZ rebalancing."
  }
  assert {
    condition = alltrue([for task in aws_ecs_task_definition.worker :
      task.network_mode == "awsvpc" && length(jsondecode(task.container_definitions)) == 1 &&
      length(jsondecode(task.container_definitions)[0].entryPoint) == 1 && jsondecode(task.container_definitions)[0].entryPoint[0] == "/usr/local/bin/oxcrawl-worker" &&
      jsondecode(task.container_definitions)[0].stopTimeout >= 60
    ])
    error_message = "No in-task databases; use the correct binary entrypoint, task networking and drain timeout."
  }
  assert {
    condition = alltrue([for lane in ["http", "browser"] :
      alltrue([for pair in [
        { name = "OXCRAWL_ORIGIN_RPS_MILLI", value = "500" },
        { name = "OXCRAWL_ORIGIN_BURST", value = "2" },
        { name = "OXCRAWL_SIGNER_MTLS_REQUIRED", value = "1" }
      ] : contains(jsondecode(aws_ecs_task_definition.worker[lane].container_definitions)[0].environment, pair)]) &&
      length(jsondecode(aws_ecs_task_definition.worker[lane].container_definitions)[0].secrets) == 4
    ])
    error_message = "Both fetch lanes must share the same regional allocation and receive signer credentials."
  }
  assert {
    condition = alltrue([for task in aws_ecs_task_definition.worker :
      contains(jsondecode(task.container_definitions)[0].environment, {
        name = "OXCRAWL_REQUEST_AUDIT_BUCKET", value = var.request_audit_bucket
      })
    ])
    error_message = "Admit proofs and fetch writes must use the same regional audit archive."
  }
  assert {
    condition     = length(jsondecode(aws_ecs_task_definition.worker["admit"].container_definitions)[0].secrets) == 1
    error_message = "Admission must not receive signer credentials."
  }
  assert {
    condition = alltrue([for task in aws_ecs_task_definition.worker :
      !contains([for item in jsondecode(task.container_definitions)[0].environment : item.name], "OXCRAWL_APPROVED_SOURCES_REQUIRED") &&
      !contains([for item in jsondecode(task.container_definitions)[0].environment : item.name], "OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT") &&
      !contains([for item in jsondecode(task.container_definitions)[0].secrets : item.name], "OXCRAWL_APPROVED_SOURCES")
    ])
    error_message = "A stack without a manifest must retain general crawler configuration."
  }
}

run "expire_only_noncurrent_content" {
  command = plan
  override_data {
    target = data.aws_s3_bucket.content_retention[0]
    values = { id = "core-test-regional", bucket_region = "ap-northeast-1" }
  }
  variables {
    release_verified                  = true
    content_noncurrent_retention_days = 17
  }
  assert {
    condition = (
      aws_s3_bucket_lifecycle_configuration.content_retention[0].bucket == var.s3_bucket &&
      length(aws_s3_bucket_lifecycle_configuration.content_retention[0].rule) == 1 &&
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.content_retention[0].rule :
        rule.status == "Enabled" &&
        one(rule.noncurrent_version_expiration).noncurrent_days == 17 &&
        one(rule.expiration).expired_object_delete_marker
      ])
    )
    error_message = "The reviewed duration must expire only noncurrent versions and expired markers in the content bucket."
  }
}

run "reject_content_retention_on_audit_bucket" {
  command = plan
  override_data {
    target = data.aws_s3_bucket.content_retention[0]
    values = { id = "core-test-audit", bucket_region = "ap-northeast-1" }
  }
  variables {
    release_verified                  = true
    content_noncurrent_retention_days = 17
    s3_bucket                         = "core-test-audit"
  }
  expect_failures = [aws_s3_bucket_lifecycle_configuration.content_retention[0]]
}

run "reject_cross_region_content_retention" {
  command = plan
  override_data {
    target = data.aws_s3_bucket.content_retention[0]
    values = { id = "core-test-regional", bucket_region = "ap-southeast-1" }
  }
  variables {
    release_verified                  = true
    content_noncurrent_retention_days = 17
  }
  expect_failures = [aws_s3_bucket_lifecycle_configuration.content_retention[0]]
}

run "approved_source_workers_use_one_pinned_manifest" {
  command = plan
  variables {
    release_verified            = true
    audit_read_token_secret_arn = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-audit-read-a1B2c3"
    approved_source_manifest = {
      secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id  = "1b319752-5c83-4df0-bcc4-eed58952c48f"
      fingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  }
  assert {
    condition = alltrue([for task in aws_ecs_task_definition.worker :
      contains(jsondecode(task.container_definitions)[0].environment, { name = "OXCRAWL_APPROVED_SOURCES_REQUIRED", value = "1" }) &&
      contains(jsondecode(task.container_definitions)[0].environment, {
        name  = "OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT"
        value = var.approved_source_manifest.fingerprint
      }) &&
      !contains([for item in jsondecode(task.container_definitions)[0].environment : item.name], "OXCRAWL_APPROVED_SOURCES") &&
      contains(jsondecode(task.container_definitions)[0].secrets, {
        name      = "OXCRAWL_APPROVED_SOURCES"
        valueFrom = "${var.approved_source_manifest.secret_arn}:::${var.approved_source_manifest.version_id}"
      })
    ])
    error_message = "Every admission and fetch replica must require the same immutable manifest version and reviewed fingerprint."
  }
  assert {
    condition = alltrue([for role, task in aws_ecs_task_definition.worker :
      contains([for item in jsondecode(task.container_definitions)[0].secrets : item.name], "OXCRAWL_AUDIT_READ_TOKEN") == (role == "admit")
    ])
    error_message = "Only the admission task should receive the operator audit credential."
  }
}

run "reject_shared_audit_and_internal_secret" {
  command = plan
  variables {
    release_verified            = true
    audit_read_token_secret_arn = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-token-test"
  }
  expect_failures = [aws_ecs_task_definition.worker["admit"]]
}

run "reject_cross_region_approved_source_secret" {
  command = plan
  variables {
    release_verified = true
    approved_source_manifest = {
      secret_arn  = "arn:aws:secretsmanager:ap-southeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id  = "1b319752-5c83-4df0-bcc4-eed58952c48f"
      fingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  }
  expect_failures = [aws_ecs_task_definition.worker["admit"], aws_ecs_task_definition.worker["http"], aws_ecs_task_definition.worker["browser"]]
}

run "reject_unpinned_approved_source_secret" {
  command = plan
  variables {
    release_verified = true
    approved_source_manifest = {
      secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id  = "AWSCURRENT"
      fingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  }
  expect_failures = [var.approved_source_manifest]
}

run "reject_invalid_approved_source_fingerprint" {
  command = plan
  variables {
    release_verified = true
    approved_source_manifest = {
      secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id  = "1b319752-5c83-4df0-bcc4-eed58952c48f"
      fingerprint = "unverified-fingerprint"
    }
  }
  expect_failures = [var.approved_source_manifest]
}
run "reject_cross_region_signer_credentials" {
  command = plan
  variables {
    release_verified = true
    region           = "ap-southeast-1"
  }
  expect_failures = [aws_ecs_task_definition.worker["http"], aws_ecs_task_definition.worker["browser"]]
}

run "singapore_worker_configuration" {
  command = plan
  override_data {
    target = data.aws_subnet.private["subnet-aaaaaaaa"]
    values = { availability_zone = "ap-southeast-1a" }
  }
  override_data {
    target = data.aws_subnet.private["subnet-bbbbbbbb"]
    values = { availability_zone = "ap-southeast-1c" }
  }
  variables {
    release_verified = true
    region           = "ap-southeast-1"
    regional_rps     = 0.35
    replicas         = { admit = 2, http = 4, browser = 3 }
    signer = {
      url                    = "https://signer-sg.example.test/v1/sign"
      identity               = "https://example.test/"
      key_id                 = "singapore-ed25519"
      public_key             = "test-public-key"
      ca_der                 = "test-ca"
      token_secret_arn       = "arn:aws:ssm:ap-southeast-1:000000000000:parameter/core/signer-token"
      client_cert_secret_arn = "arn:aws:ssm:ap-southeast-1:000000000000:parameter/core/signer-cert"
      client_key_secret_arn  = "arn:aws:ssm:ap-southeast-1:000000000000:parameter/core/signer-key"
    }
  }
  assert {
    condition     = alltrue([for role, svc in aws_ecs_service.worker : svc.desired_count == var.replicas[role]])
    error_message = "Singapore must scale HTTP and browser independently."
  }
  assert {
    condition = alltrue([for lane in ["http", "browser"] :
      alltrue([for pair in [
        { name = "OXCRAWL_CLUSTER_REGION", value = "ap-southeast-1" },
        { name = "OXCRAWL_S3_REGION", value = "ap-southeast-1" },
        { name = "OXCRAWL_ORIGIN_RPS_MILLI", value = "350" },
        { name = "OXCRAWL_SIGNER_URL", value = "https://signer-sg.example.test/v1/sign" }
      ] : contains(jsondecode(aws_ecs_task_definition.worker[lane].container_definitions)[0].environment, pair)])
    ])
    error_message = "Singapore workers must carry Singapore routing, storage and signing configuration and their explicit budget."
  }
}

run "reject_single_replica_service" {
  command = plan
  variables {
    release_verified = true
    replicas         = { admit = 2, http = 2, browser = 1 }
  }
  expect_failures = [var.replicas]
}

override_data {
  target = data.aws_subnet.quorum["subnet-aaaaaaaa"]
  values = { availability_zone = "ap-northeast-1a", vpc_id = "vpc-aaaaaaaa" }
}
override_data {
  target = data.aws_subnet.quorum["subnet-bbbbbbbb"]
  values = { availability_zone = "ap-northeast-1c", vpc_id = "vpc-aaaaaaaa" }
}
override_data {
  target = data.aws_subnet.quorum["subnet-cccccccc"]
  values = { availability_zone = "ap-northeast-1d", vpc_id = "vpc-aaaaaaaa" }
}
override_data {
  target = data.aws_subnet.public["subnet-dddddddd"]
  values = { availability_zone = "ap-northeast-1a", vpc_id = "vpc-aaaaaaaa" }
}
override_data {
  target = data.aws_subnet.public["subnet-eeeeeeee"]
  values = { availability_zone = "ap-northeast-1c", vpc_id = "vpc-aaaaaaaa" }
}

run "plan_complete_three_az_cutover" {
  command = plan
  variables {
    release_verified = true
    pd_endpoints     = []
    approved_source_manifest = {
      secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id  = "1b319752-5c83-4df0-bcc4-eed58952c48f"
      fingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
    quorum = {
      subnet_ids       = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
      ami_id           = "ami-aaaaaaaa"
      instance_profile = "quorum-test"
      pd_instance_type = "m7i.large"
      kv_instance_type = "m7i.xlarge"
      pd_disk_gib      = 50
      kv_disk_gib      = 100
      kms_key_arn      = "arn:aws:kms:ap-northeast-1:000000000000:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    }
    gateway_database = {
      engine_version    = "17.4"
      instance_class    = "db.m7g.large"
      storage_gib       = 100
      kms_key_arn       = "arn:aws:kms:ap-northeast-1:000000000000:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      peer_client_cidrs = ["10.81.1.0/24"]
    }
    admit_tls = {
      hostname        = "admit-tokyo.example.test"
      zone_id         = "Z0000000000000000001"
      certificate_arn = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      peer_cidrs      = ["10.81.1.0/24"]
    }
    application = {
      public_subnet_ids        = ["subnet-dddddddd", "subnet-eeeeeeee"]
      certificate_arn          = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      gateway_image            = "example/gateway@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      web_image                = "example/web@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      execution_role_arn       = "arn:aws:iam::000000000000:role/app-execution"
      gateway_task_role_arn    = "arn:aws:iam::000000000000:role/gateway-task"
      web_task_role_arn        = "arn:aws:iam::000000000000:role/web-task"
      database_writer_hostname = "shared-gateway.example.rds.amazonaws.com"
      database_url_secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:gateway-db"
      database_ca_secret_arn   = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/gateway-db-ca"
      peer = {
        url              = "https://admit-singapore.example.test"
        token_secret_arn = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/peer-token"
      }
    }
    signer = {
      url                    = "https://signer.example.test/v1/sign"
      identity               = "https://example.test/"
      key_id                 = "arn:aws:kms:ap-northeast-1:000000000000:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      public_key             = "test-public-key"
      ca_der                 = "test-ca"
      token_secret_arn       = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/core/signer-token"
      client_cert_secret_arn = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/core/signer-cert"
      client_key_secret_arn  = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/core/signer-key"
    }
    signing_service = {
      asg_arn                = "arn:aws:autoscaling:ap-northeast-1:000000000000:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/signer"
      task_security_group_id = "sg-cccccccc"
      execution_role_arn     = "arn:aws:iam::000000000000:role/signer-execution"
      task_role_arn          = "arn:aws:iam::000000000000:role/signer-task"
      hostname               = "signer.example.test"
      zone_id                = "Z0000000000000000002"
      certificate_arn        = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      trust_store_arn        = "arn:aws:elasticloadbalancing:ap-northeast-1:000000000000:truststore/signer/aaaaaaaaaaaaaaaa"
    }
  }
  assert {
    condition = length(aws_instance.data) == 6 && length(local.managed_pd) == 3 && alltrue([
      for disk in aws_instance.data : disk.root_block_device[0].encrypted && !disk.root_block_device[0].delete_on_termination && disk.root_block_device[0].kms_key_id == var.quorum.kms_key_arn
    ])
    error_message = "The quorum requires three PD and three TiKV hosts with encrypted retained state."
  }
  assert {
    condition     = aws_db_instance.gateway[0].multi_az && !aws_db_instance.gateway[0].publicly_accessible && aws_db_instance.gateway[0].deletion_protection && aws_db_instance.gateway[0].backup_retention_period >= 7
    error_message = "The shared account database requires a private standby and protected backups."
  }
  assert {
    condition = aws_db_instance.gateway[0].storage_encrypted && aws_db_instance.gateway[0].kms_key_id == var.gateway_database.kms_key_arn && aws_db_instance.gateway[0].master_user_secret_kms_key_id == var.gateway_database.kms_key_arn && contains(
      [for parameter in aws_db_parameter_group.gateway[0].parameter : parameter.value if parameter.name == "rds.force_ssl"], "1"
    )
    error_message = "The Gateway database and credential must use the reviewed key, and the database must require TLS."
  }
  assert {
    condition     = alltrue([for app in aws_ecs_service.application : app.desired_count == 2 && app.availability_zone_rebalancing == "ENABLED"]) && aws_ecs_service.signer[0].desired_count == 2 && aws_lb_listener.signer[0].mutual_authentication[0].mode == "verify" && aws_lb.signer[0].internal
    error_message = "Gateway, Web, and isolated mTLS signing must have redundant tasks."
  }
  assert {
    condition     = aws_lb_listener.admit_tls[0].protocol == "HTTPS" && length(aws_lb_listener_rule.evidence) == 4
    error_message = "Expose only the required evidence paths and provide private HTTPS to regional Gateways."
  }
  assert {
    condition = contains(jsondecode(aws_ecs_task_definition.application["gateway"].container_definitions)[0].environment, {
      name  = "OXCRAWL_GATEWAY_SOURCE_POLICY_FINGERPRINT"
      value = var.approved_source_manifest.fingerprint
      }) && contains(jsondecode(aws_ecs_task_definition.application["gateway"].container_definitions)[0].environment, {
      name  = "OXCRAWL_COMPACT_BILLING_SUBMISSIONS"
      value = "1"
    }) && length(jsondecode(aws_ecs_task_definition.application["web"].container_definitions)[0].environment) == 0
    error_message = "Gateway must receive the reviewed policy and enable billing submission cleanup."
  }
}

run "reject_approved_pool_without_reviewed_fingerprint" {
  command = plan
  variables {
    release_verified = true
    approved_source_manifest = {
      secret_arn = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id = "1b319752-5c83-4df0-bcc4-eed58952c48f"
    }
  }
  expect_failures = [var.approved_source_manifest]
}

run "reject_gateway_source_policy_environment_override" {
  command = plan
  variables {
    release_verified = true
    admit_tls = {
      hostname        = "admit-tokyo.example.test"
      zone_id         = "Z0000000000000000001"
      certificate_arn = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    }
    application = {
      public_subnet_ids        = ["subnet-dddddddd", "subnet-eeeeeeee"]
      certificate_arn          = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      gateway_image            = "example/gateway@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      web_image                = "example/web@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      execution_role_arn       = "arn:aws:iam::000000000000:role/app-execution"
      gateway_task_role_arn    = "arn:aws:iam::000000000000:role/gateway-task"
      web_task_role_arn        = "arn:aws:iam::000000000000:role/web-task"
      database_writer_hostname = "shared-gateway.example.rds.amazonaws.com"
      database_url_secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:gateway-db"
      database_ca_secret_arn   = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/gateway-db-ca"
      environment = {
        OXCRAWL_GATEWAY_SOURCE_POLICY_FINGERPRINT = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      }
    }
  }
  expect_failures = [var.application]
}

run "reject_disabling_scoped_gateway_billing_cleanup" {
  command = plan
  variables {
    release_verified = true
    approved_source_manifest = {
      secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:core-approved-sources-a1B2c3"
      version_id  = "1b319752-5c83-4df0-bcc4-eed58952c48f"
      fingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
    admit_tls = {
      hostname        = "admit-tokyo.example.test"
      zone_id         = "Z0000000000000000001"
      certificate_arn = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    }
    application = {
      public_subnet_ids        = ["subnet-dddddddd", "subnet-eeeeeeee"]
      certificate_arn          = "arn:aws:acm:ap-northeast-1:000000000000:certificate/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
      gateway_image            = "example/gateway@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      web_image                = "example/web@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      execution_role_arn       = "arn:aws:iam::000000000000:role/app-execution"
      gateway_task_role_arn    = "arn:aws:iam::000000000000:role/gateway-task"
      web_task_role_arn        = "arn:aws:iam::000000000000:role/web-task"
      database_writer_hostname = "shared-gateway.example.rds.amazonaws.com"
      database_url_secret_arn  = "arn:aws:secretsmanager:ap-northeast-1:000000000000:secret:gateway-db"
      database_ca_secret_arn   = "arn:aws:ssm:ap-northeast-1:000000000000:parameter/gateway-db-ca"
      environment              = { OXCRAWL_COMPACT_BILLING_SUBMISSIONS = "0" }
    }
  }
  expect_failures = [aws_ecs_task_definition.application["gateway"]]
}

run "reject_quorum_spread_across_only_two_azs" {
  command = plan
  override_data {
    target = data.aws_subnet.quorum["subnet-cccccccc"]
    values = { availability_zone = "ap-northeast-1c", vpc_id = "vpc-aaaaaaaa" }
  }
  variables {
    release_verified = true
    pd_endpoints     = []
    quorum = {
      subnet_ids       = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
      ami_id           = "ami-aaaaaaaa"
      instance_profile = "quorum-test"
      pd_instance_type = "m7i.large"
      kv_instance_type = "m7i.xlarge"
      pd_disk_gib      = 50
      kv_disk_gib      = 100
      kms_key_arn      = "arn:aws:kms:ap-northeast-1:000000000000:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    }
  }
  expect_failures = [aws_security_group.quorum[0]]
}

run "reject_cross_region_data_encryption_keys" {
  command = plan
  variables {
    release_verified = true
    pd_endpoints     = []
    quorum = {
      subnet_ids       = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
      ami_id           = "ami-aaaaaaaa"
      instance_profile = "quorum-test"
      pd_instance_type = "m7i.large"
      kv_instance_type = "m7i.xlarge"
      pd_disk_gib      = 50
      kv_disk_gib      = 100
      kms_key_arn      = "arn:aws:kms:ap-southeast-1:000000000000:key/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    }
    gateway_database = {
      engine_version = "17.4"
      instance_class = "db.m7g.large"
      storage_gib    = 100
      kms_key_arn    = "arn:aws:kms:ap-southeast-1:000000000000:key/mrk-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  }
  expect_failures = [aws_security_group.quorum[0], aws_db_instance.gateway[0]]
}

run "tokyo_only_preserves_existing_origin_allocation" {
  command = plan
  variables {
    release_verified = true
    deployment_scope = "tokyo-only"
    regional_rps     = 1
  }
  assert {
    condition = alltrue([for lane in ["http", "browser"] :
      contains(jsondecode(aws_ecs_task_definition.worker[lane].container_definitions)[0].environment,
      { name = "OXCRAWL_ORIGIN_RPS_MILLI", value = "1000" })
    ])
    error_message = "Tokyo-only cutover must retain the current 1000 milli-RPS allocation."
  }
}

run "reject_unsplit_dual_region_budget" {
  command = plan
  variables {
    release_verified = true
    regional_rps     = 1
  }
  expect_failures = [aws_ecs_cluster.regional]
}
