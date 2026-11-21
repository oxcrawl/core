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
