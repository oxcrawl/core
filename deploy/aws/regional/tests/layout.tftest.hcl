mock_provider "aws" {}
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
  worker_image              = "example/worker@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  browser_image             = "example/browser@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
}
run "reject_unverified_release" {
  command         = plan
  expect_failures = [aws_ecs_cluster.regional]
}
run "separate_stateless_services" {
  command = plan
  variables { release_verified = true }
  assert {
    condition     = length(aws_ecs_service.worker) == 3 && alltrue([for svc in aws_ecs_service.worker : svc.desired_count == 2])
    error_message = "Start two replicas of each independent service."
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
    condition     = aws_appautoscaling_target.worker["http"].max_capacity == 128 && aws_appautoscaling_target.worker["browser"].max_capacity == 128
    error_message = "Execution lanes must scale independently to the configured ceiling."
  }
}
