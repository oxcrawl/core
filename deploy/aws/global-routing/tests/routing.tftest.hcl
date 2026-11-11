mock_provider "aws" {}
variables {
  zone_id  = "Z0000000000000"
  hostname = "crawl.example.com"
  gateways = {
    ap-northeast-1 = { dns_name = "tokyo.example.com", zone_id = "Z0000000000001" }
    ap-southeast-1 = { dns_name = "singapore.example.com", zone_id = "Z0000000000002" }
  }
}
run "reject_unverified_owner_routing" {
  command         = plan
  expect_failures = [aws_route53_record.regional]
}
run "route_new_work_to_healthy_regional_gateways" {
  command = plan
  variables { routing_verified = true }
  assert {
    condition     = length(aws_route53_record.regional) == 2 && alltrue([for route in aws_route53_record.regional : route.alias[0].evaluate_target_health])
    error_message = "Each region needs a separate health-evaluated gateway alias."
  }
}
