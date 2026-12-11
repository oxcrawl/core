variable "quorum" {
  description = "Fresh three-AZ PD/TiKV deployment. Ubuntu 26.04 Linux 7.0 AMI contains pinned upstream binaries in /usr/local/bin."
  type = object({
    subnet_ids       = set(string)
    ami_id           = string
    instance_profile = string
    pd_instance_type = string
    kv_instance_type = string
    pd_disk_gib      = number
    kv_disk_gib      = number
    kms_key_arn      = string
  })
  default = null
  validation {
    condition     = var.quorum == null ? true : length(var.quorum.subnet_ids) == 3
    error_message = "Supply exactly three subnets in three different availability zones."
  }
}

variable "gateway_database" {
  description = "Create the shared Gateway writer in its home region. Other regions use this writer over private connectivity."
  type = object({
    engine_version            = string
    instance_class            = string
    storage_gib               = number
    kms_key_arn               = string
    client_security_group_ids = optional(set(string), [])
    peer_client_cidrs         = optional(set(string), [])
  })
  default = null
  validation {
    condition = var.gateway_database == null ? true : can(regex("^17[.][0-9]+$", var.gateway_database.engine_version)) && alltrue([
      for cidr in var.gateway_database.peer_client_cidrs : can(cidrhost(cidr, 0)) && !endswith(cidr, "/0")
    ])
    error_message = "Pin a PostgreSQL 17 minor version and scope all writer access to Gateway clients."
  }
}

data "aws_subnet" "quorum" {
  for_each = var.quorum == null ? toset([]) : var.quorum.subnet_ids
  id       = each.value
}

locals {
  regional_kms_key_arn_pattern = "^arn:aws:kms:${var.region}:[0-9]{12}:key/([0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}|mrk-[0-9a-f]{32})$"
  data_nodes = merge([
    for subnet_id, subnet in data.aws_subnet.quorum : {
      for role in ["pd", "tikv"] : "${role}-${subnet_id}" => {
        role      = role
        subnet_id = subnet_id
        az        = subnet.availability_zone
      }
    }
  ]...)
  managed_pd = [
    for name, node in aws_network_interface.data : "${node.private_ip}:2379" if local.data_nodes[name].role == "pd"
  ]
  effective_pd   = var.quorum == null ? var.pd_endpoints : local.managed_pd
  quorum_ports   = toset(["2379", "2380", "20160"])
  quorum_clients = toset(concat(var.task_security_group_ids, var.signing_service == null ? [] : [var.signing_service.task_security_group_id]))
}

resource "aws_security_group" "quorum" {
  count       = var.quorum == null ? 0 : 1
  name        = "${var.name}-quorum"
  description = "Regional PD and TiKV membership"
  vpc_id      = var.vpc_id
  lifecycle {
    precondition {
      condition     = var.release_verified
      error_message = "Verify the release and recovery procedure before creating the regional quorum."
    }
    precondition {
      condition     = can(regex(local.regional_kms_key_arn_pattern, var.quorum.kms_key_arn))
      error_message = "Use a KMS key ARN in the quorum's region."
    }
    precondition {
      condition = length(distinct([for subnet in data.aws_subnet.quorum : subnet.availability_zone])) == 3 && alltrue([
        for subnet in data.aws_subnet.quorum : subnet.vpc_id == var.vpc_id
      ])
      error_message = "The quorum must use three AZs within the regional VPC."
    }
  }
}

resource "aws_vpc_security_group_ingress_rule" "quorum_member" {
  for_each                     = var.quorum == null ? toset([]) : local.quorum_ports
  security_group_id            = aws_security_group.quorum[0].id
  referenced_security_group_id = aws_security_group.quorum[0].id
  ip_protocol                  = "tcp"
  from_port                    = tonumber(each.key)
  to_port                      = tonumber(each.key)
}

resource "aws_vpc_security_group_ingress_rule" "quorum_client" {
  for_each = var.quorum == null ? {} : {
    for pair in setproduct(local.quorum_clients, ["2379", "20160"]) : "${pair[0]}:${pair[1]}" => pair
  }
  security_group_id            = aws_security_group.quorum[0].id
  referenced_security_group_id = each.value[0]
  ip_protocol                  = "tcp"
  from_port                    = tonumber(each.value[1])
  to_port                      = tonumber(each.value[1])
}

resource "aws_vpc_security_group_egress_rule" "quorum_member" {
  for_each                     = var.quorum == null ? toset([]) : local.quorum_ports
  security_group_id            = aws_security_group.quorum[0].id
  referenced_security_group_id = aws_security_group.quorum[0].id
  ip_protocol                  = "tcp"
  from_port                    = tonumber(each.key)
  to_port                      = tonumber(each.key)
}

# A production profile may reach SSM and backup endpoints over private networking.
resource "aws_vpc_security_group_egress_rule" "quorum_management" {
  count             = var.quorum == null ? 0 : 1
  security_group_id = aws_security_group.quorum[0].id
  cidr_ipv4         = data.aws_vpc.regional.cidr_block
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

data "aws_vpc" "regional" {
  id = var.vpc_id
}

resource "aws_network_interface" "data" {
  for_each        = local.data_nodes
  subnet_id       = each.value.subnet_id
  security_groups = [aws_security_group.quorum[0].id]
  tags            = { Name = "${var.name}-${each.key}" }
  lifecycle { prevent_destroy = true }
}

resource "aws_instance" "data" {
  for_each                    = local.data_nodes
  ami                         = var.quorum.ami_id
  instance_type               = each.value.role == "pd" ? var.quorum.pd_instance_type : var.quorum.kv_instance_type
  iam_instance_profile        = var.quorum.instance_profile
  disable_api_termination     = true
  user_data_replace_on_change = true
  metadata_options {
    http_endpoint = "enabled"
    http_tokens   = "required"
  }
  network_interface {
    device_index         = 0
    network_interface_id = aws_network_interface.data[each.key].id
  }
  root_block_device {
    encrypted             = true
    kms_key_id            = var.quorum.kms_key_arn
    delete_on_termination = false
    volume_type           = "gp3"
    volume_size           = each.value.role == "pd" ? var.quorum.pd_disk_gib : var.quorum.kv_disk_gib
  }
  user_data = templatefile("${path.module}/quorum-node.sh.tftpl", {
    role = each.value.role
    az   = each.value.az
    node = each.key
    ip   = aws_network_interface.data[each.key].private_ip
    pd   = join(",", local.managed_pd)
    initial_cluster = join(",", [
      for name, node in aws_network_interface.data : "${name}=http://${node.private_ip}:2380" if local.data_nodes[name].role == "pd"
    ])
  })
  tags        = { Name = "${var.name}-${each.key}", Role = each.value.role, Backup = "regional-quorum" }
  volume_tags = { Name = "${var.name}-${each.key}", Backup = "regional-quorum" }
  lifecycle { prevent_destroy = true }
}

resource "aws_db_subnet_group" "gateway" {
  count      = var.gateway_database == null ? 0 : 1
  name       = "${var.name}-gateway"
  subnet_ids = var.private_subnet_ids
}

resource "aws_security_group" "gateway_database" {
  count       = var.gateway_database == null ? 0 : 1
  name        = "${var.name}-gateway-postgres"
  description = "Shared Gateway PostgreSQL writer"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "gateway_database" {
  for_each                     = var.gateway_database == null ? toset([]) : var.gateway_database.client_security_group_ids
  security_group_id            = aws_security_group.gateway_database[0].id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_vpc_security_group_ingress_rule" "gateway_database_peer" {
  for_each          = var.gateway_database == null ? toset([]) : var.gateway_database.peer_client_cidrs
  security_group_id = aws_security_group.gateway_database[0].id
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = 5432
  to_port           = 5432
}

resource "aws_db_parameter_group" "gateway" {
  count  = var.gateway_database == null ? 0 : 1
  name   = "${var.name}-gateway-pg17"
  family = "postgres17"
  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }
}

resource "aws_db_instance" "gateway" {
  count                         = var.gateway_database == null ? 0 : 1
  identifier                    = "${var.name}-gateway"
  engine                        = "postgres"
  engine_version                = var.gateway_database.engine_version
  instance_class                = var.gateway_database.instance_class
  allocated_storage             = var.gateway_database.storage_gib
  storage_type                  = "gp3"
  storage_encrypted             = true
  kms_key_id                    = var.gateway_database.kms_key_arn
  multi_az                      = true
  publicly_accessible           = false
  db_subnet_group_name          = aws_db_subnet_group.gateway[0].name
  parameter_group_name          = aws_db_parameter_group.gateway[0].name
  vpc_security_group_ids        = [aws_security_group.gateway_database[0].id]
  db_name                       = "crawl4rs"
  username                      = "gateway_admin"
  manage_master_user_password   = true
  master_user_secret_kms_key_id = var.gateway_database.kms_key_arn
  backup_retention_period       = 14
  copy_tags_to_snapshot         = true
  deletion_protection           = true
  skip_final_snapshot           = false
  final_snapshot_identifier     = "${var.name}-gateway-final"
  auto_minor_version_upgrade    = false
  apply_immediately             = false
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.release_verified
      error_message = "Verify the PostgreSQL backup, restore and migration plan before creating the writer."
    }
    precondition {
      condition     = can(regex(local.regional_kms_key_arn_pattern, var.gateway_database.kms_key_arn))
      error_message = "Use a KMS key ARN in the Gateway writer's region."
    }
  }
}

output "regional_pd_endpoints" { value = local.effective_pd }
output "gateway_database_writer" { value = try(aws_db_instance.gateway[0].address, null) }
