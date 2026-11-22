terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}

provider "aws" {
  region = "ap-northeast-1"
}
provider "aws" {
  alias  = "singapore"
  region = "ap-southeast-1"
}

variable "tokyo" {
  type = object({
    vpc_id          = string
    route_table_ids = set(string)
    cidrs           = set(string)
    admit_zone_id   = string
  })
}
variable "singapore" {
  type = object({
    vpc_id          = string
    route_table_ids = set(string)
    cidrs           = set(string)
    admit_zone_id   = string
  })
}
variable "network_verified" {
  description = "Confirm isolated, non-overlapping VPCs and the approved route tables before enabling the interconnect."
  type        = bool
  default     = false
}

data "aws_vpc" "tokyo" { id = var.tokyo.vpc_id }
data "aws_vpc" "singapore" {
  provider = aws.singapore
  id       = var.singapore.vpc_id
}

resource "aws_vpc_peering_connection" "gateway" {
  vpc_id      = var.tokyo.vpc_id
  peer_vpc_id = var.singapore.vpc_id
  peer_region = "ap-southeast-1"
  auto_accept = false
  tags        = { Name = "oxcrawl-regional-gateway" }
  lifecycle {
    precondition {
      condition = alltrue([
        for cidr in var.tokyo.cidrs : contains(data.aws_vpc.tokyo.cidr_block_associations[*].cidr_block, cidr)
        ]) && alltrue([
        for cidr in var.singapore.cidrs : contains(data.aws_vpc.singapore.cidr_block_associations[*].cidr_block, cidr)
      ]) && length(var.tokyo.cidrs) > 0 && length(var.singapore.cidrs) > 0
      error_message = "Route only explicit CIDRs attached to the two regional VPCs."
    }
    precondition {
      condition     = var.network_verified && length(var.tokyo.route_table_ids) > 0 && length(var.singapore.route_table_ids) > 0 && var.tokyo.admit_zone_id != var.singapore.admit_zone_id
      error_message = "Verify both VPC route sets and separate Admit private zones before enabling the interconnect."
    }
  }
}

resource "aws_vpc_peering_connection_accepter" "gateway" {
  provider                  = aws.singapore
  vpc_peering_connection_id = aws_vpc_peering_connection.gateway.id
  auto_accept               = true
}

resource "aws_vpc_peering_connection_options" "tokyo" {
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.gateway.id
  requester { allow_remote_vpc_dns_resolution = true }
}

resource "aws_vpc_peering_connection_options" "singapore" {
  provider                  = aws.singapore
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.gateway.id
  accepter { allow_remote_vpc_dns_resolution = true }
}

resource "aws_route" "tokyo" {
  for_each = {
    for route in setproduct(var.tokyo.route_table_ids, var.singapore.cidrs) :
    "${route[0]}:${route[1]}" => route
  }
  route_table_id            = each.value[0]
  destination_cidr_block    = each.value[1]
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.gateway.id
}

resource "aws_route" "singapore" {
  provider = aws.singapore
  for_each = {
    for route in setproduct(var.singapore.route_table_ids, var.tokyo.cidrs) :
    "${route[0]}:${route[1]}" => route
  }
  route_table_id            = each.value[0]
  destination_cidr_block    = each.value[1]
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.gateway.id
}

resource "aws_route53_zone_association" "tokyo_admit_in_singapore" {
  provider   = aws.singapore
  zone_id    = var.tokyo.admit_zone_id
  vpc_id     = var.singapore.vpc_id
  vpc_region = "ap-southeast-1"
  depends_on = [aws_vpc_peering_connection_options.tokyo, aws_vpc_peering_connection_options.singapore]
}

resource "aws_route53_zone_association" "singapore_admit_in_tokyo" {
  zone_id    = var.singapore.admit_zone_id
  vpc_id     = var.tokyo.vpc_id
  vpc_region = "ap-northeast-1"
  depends_on = [aws_vpc_peering_connection_options.tokyo, aws_vpc_peering_connection_options.singapore]
}
