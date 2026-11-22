mock_provider "aws" {}
mock_provider "aws" { alias = "singapore" }

override_data {
  target = data.aws_vpc.tokyo
  values = { cidr_block_associations = [{ cidr_block = "10.80.0.0/16" }] }
}
override_data {
  target = data.aws_vpc.singapore
  values = { cidr_block_associations = [{ cidr_block = "10.81.0.0/16" }] }
}
variables {
  tokyo     = { vpc_id = "vpc-aaaaaaaa", route_table_ids = ["rtb-aaaaaaaa"], cidrs = ["10.80.0.0/16"], admit_zone_id = "Z1111" }
  singapore = { vpc_id = "vpc-bbbbbbbb", route_table_ids = ["rtb-bbbbbbbb"], cidrs = ["10.81.0.0/16"], admit_zone_id = "Z2222" }
}
run "refuse_unverified_peer" {
  command         = plan
  expect_failures = [aws_vpc_peering_connection.gateway]
}
run "route_only_between_private_vpcs" {
  command = plan
  variables { network_verified = true }
  assert {
    condition     = aws_route.tokyo["rtb-aaaaaaaa:10.81.0.0/16"].destination_cidr_block == "10.81.0.0/16" && aws_route.singapore["rtb-bbbbbbbb:10.80.0.0/16"].destination_cidr_block == "10.80.0.0/16"
    error_message = "Peering must create the two private routes without a default route."
  }
}
