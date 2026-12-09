# Not the running stack. The live service is the host-network task in
# task-definition.json on the crawl4rs ECS cluster in ap-northeast-1.
# Do not apply this file.
#
# Private TiKV cluster plus the public API.
# State is TiKV. HTML, screenshots, and PDF are the only objects in S3.

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74"
    }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "api_image" {
  type = string
}

variable "api_keys" {
  type      = string
  sensitive = true
}

locals {
  azs = ["${var.region}a", "${var.region}b", "${var.region}c"]
}

resource "aws_vpc" "main" {
  cidr_block           = "10.40.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "crawl4rs" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = true
  tags                    = { Name = "crawl4rs-public-${count.index}" }
}

resource "aws_subnet" "private" {
  count             = 3
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index + 10)
  availability_zone = local.azs[count.index]
  tags              = { Name = "crawl4rs-private-${count.index}" }
}

resource "aws_eip" "nat" {
  domain = "vpc"
}

resource "aws_nat_gateway" "main" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id
  tags          = { Name = "crawl4rs" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.main.id
  }
}

resource "aws_route_table_association" "private" {
  count          = 3
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

resource "aws_security_group" "alb" {
  name   = "crawl4rs-alb"
  vpc_id = aws_vpc.main.id
  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "api" {
  name   = "crawl4rs-api"
  vpc_id = aws_vpc.main.id
  ingress {
    from_port       = 8080
    to_port         = 8080
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "tikv" {
  name   = "crawl4rs-tikv"
  vpc_id = aws_vpc.main.id
  ingress {
    description     = "PD client from API"
    from_port       = 2379
    to_port         = 2379
    protocol        = "tcp"
    security_groups = [aws_security_group.api.id]
  }
  ingress {
    description = "PD client from TiKV"
    from_port   = 2379
    to_port     = 2379
    protocol    = "tcp"
    self        = true
  }
  ingress {
    description = "PD peer"
    from_port   = 2380
    to_port     = 2380
    protocol    = "tcp"
    self        = true
  }
  ingress {
    description     = "TiKV"
    from_port       = 20160
    to_port         = 20160
    protocol        = "tcp"
    security_groups = [aws_security_group.api.id]
  }
  ingress {
    description = "TiKV peer"
    from_port   = 20160
    to_port     = 20160
    protocol    = "tcp"
    self        = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_s3_bucket" "bodies" {
  bucket_prefix = "crawl4rs-bodies-"
}

resource "aws_s3_bucket_public_access_block" "bodies" {
  bucket                  = aws_s3_bucket.bodies.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "bodies" {
  bucket = aws_s3_bucket.bodies.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "bodies" {
  bucket = aws_s3_bucket.bodies.id
  rule {
    id     = "expire-bodies"
    status = "Enabled"
    filter {}
    expiration {
      days = 14
    }
  }
}

data "aws_iam_policy_document" "task" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.bodies.arn}/*"]
  }
}

resource "aws_iam_role" "task" {
  name               = "crawl4rs-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "task" {
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task.json
}

resource "aws_iam_role" "execution" {
  name               = "crawl4rs-execution"
  assume_role_policy = aws_iam_role.task.assume_role_policy
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

variable "ubuntu_ecs_ami_id" {
  description = "Pinned Ubuntu 26.04 x86_64 Linux 7.0 AMI with Docker and a configured ECS agent service. Enable the agent through user data."
  type        = string
  validation {
    condition     = can(regex("^ami-[0-9a-f]{17}$", var.ubuntu_ecs_ami_id))
    error_message = "Supply the ID of the verified Ubuntu 26.04 ECS AMI."
  }
}

resource "aws_ecs_cluster" "main" {
  name = "crawl4rs"
}

resource "aws_iam_role" "ecs_instance" {
  name = "crawl4rs-ecs-instance"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_instance" {
  role       = aws_iam_role.ecs_instance.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEC2ContainerServiceforEC2Role"
}

resource "aws_iam_instance_profile" "ecs" {
  name = "crawl4rs-ecs"
  role = aws_iam_role.ecs_instance.name
}

resource "aws_launch_template" "api" {
  name_prefix   = "crawl4rs-api-"
  image_id      = var.ubuntu_ecs_ami_id
  instance_type = "c7i.large"
  iam_instance_profile {
    name = aws_iam_instance_profile.ecs.name
  }
  vpc_security_group_ids = [aws_security_group.api.id]
  user_data = base64encode(templatefile("${path.module}/ecs-host.sh", {
    ecs_cluster = aws_ecs_cluster.main.name
  }))
}

resource "aws_autoscaling_group" "api" {
  name                = "crawl4rs-api"
  max_size            = 4
  min_size            = 2
  desired_capacity    = 2
  vpc_zone_identifier = aws_subnet.private[*].id
  launch_template {
    id      = aws_launch_template.api.id
    version = "$Latest"
  }
  tag {
    key                 = "Name"
    value               = "crawl4rs-api"
    propagate_at_launch = true
  }
}

resource "aws_ecs_task_definition" "api" {
  family                   = "crawl4rs-api"
  network_mode             = "host"
  requires_compatibilities = ["EC2"]
  task_role_arn            = aws_iam_role.task.arn
  execution_role_arn       = aws_iam_role.execution.arn
  container_definitions = jsonencode([{
    name  = "api"
    image = var.api_image
    essential = true
    portMappings = [{ containerPort = 8080, hostPort = 8080, protocol = "tcp" }]
    environment = [
      { name = "CRAWL4RS_PUBLIC", value = "1" },
      { name = "CRAWL4RS_TIKV_PD", value = join(",", [for ip in aws_instance.pd[*].private_ip : "${ip}:2379"]) },
      { name = "CRAWL4RS_S3_BUCKET", value = aws_s3_bucket.bodies.bucket },
      { name = "CRAWL4RS_S3_REGION", value = var.region },
      { name = "CRAWL4RS_API_KEYS", value = var.api_keys },
    ]
  }])
}

resource "aws_ecs_service" "api" {
  name            = "api"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = 2
  launch_type     = "EC2"
  load_balancer {
    target_group_arn = aws_lb_target_group.api.arn
    container_name   = "api"
    container_port   = 8080
  }
  depends_on = [aws_autoscaling_group.api, aws_lb_listener.https]
}

resource "aws_lb" "api" {
  name               = "crawl4rs"
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = aws_subnet.public[*].id
}

resource "aws_lb_target_group" "api" {
  name     = "crawl4rs-api"
  port     = 8080
  protocol = "HTTP"
  vpc_id   = aws_vpc.main.id
  health_check {
    path = "/health"
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.api.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.certificate_arn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

variable "certificate_arn" {
  type = string
}

locals {
  pd_ips = [for i in range(3) : cidrhost(cidrsubnet(aws_vpc.main.cidr_block, 8, i + 10), 10)]
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"]
  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-resolute-26.04-amd64-server-*"]
  }
}

resource "aws_instance" "pd" {
  count                  = 3
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = "c7i.large"
  subnet_id              = aws_subnet.private[count.index].id
  private_ip             = local.pd_ips[count.index]
  vpc_security_group_ids = [aws_security_group.tikv.id]
  user_data = templatefile("${path.module}/node.sh", {
    role      = "pd"
    index     = count.index
    advertise = local.pd_ips[count.index]
    peers     = join(",", [for i, ip in local.pd_ips : "pd${i}=http://${ip}:2380"])
    pd        = ""
  })
  tags = { Name = "crawl4rs-pd-${count.index}" }
}

resource "aws_instance" "tikv" {
  count                  = 3
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = "i3.large"
  subnet_id              = aws_subnet.private[count.index].id
  vpc_security_group_ids = [aws_security_group.tikv.id]
  user_data = templatefile("${path.module}/node.sh", {
    role      = "tikv"
    index     = count.index
    advertise = ""
    peers     = ""
    pd        = join(",", [for ip in local.pd_ips : "${ip}:2379"])
  })
  tags = { Name = "crawl4rs-tikv-${count.index}" }
}

output "tikv_pd" {
  value = join(",", [for ip in aws_instance.pd[*].private_ip : "${ip}:2379"])
}

output "bodies_bucket" {
  value = aws_s3_bucket.bodies.bucket
}

output "alb_dns" {
  value = aws_lb.api.dns_name
}
