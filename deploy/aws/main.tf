# Three-node Nimbus-KV cluster on AWS.
#
# Architecture:
#   - Three t3.small EC2 instances in distinct AZs of one region.
#   - Each instance has a 20 GiB gp3 EBS volume mounted at /data.
#   - An internet-facing ALB fronts the three instances on port 80.
#   - A security group permits 7070 between instances and 80 from the world.
#
# Cost note: ~$45/month at idle. The benchmarks/ folder uses m5.large; bump
# instance_type to "m5.large" before reproducing those numbers.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

variable "region"        { default = "us-west-2" }
variable "instance_type" { default = "t3.small" }
variable "ami_id"        { default = "ami-0c0d3776ef525d5dd" }  # Amazon Linux 2023 us-west-2
variable "key_name"      { default = "" }                       # optional SSH key

# ---------- network ----------
data "aws_vpc" "default" { default = true }
data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

# ---------- security groups ----------
resource "aws_security_group" "alb" {
  name        = "nimbus-alb"
  description = "ALB ingress from the internet"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    from_port   = 80
    to_port     = 80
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

resource "aws_security_group" "nodes" {
  name        = "nimbus-nodes"
  description = "Node-to-node + ALB-to-node"
  vpc_id      = data.aws_vpc.default.id

  # ALB → node
  ingress {
    from_port       = 7070
    to_port         = 7070
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }
  # node ↔ node (replication)
  ingress {
    from_port = 7070
    to_port   = 7070
    protocol  = "tcp"
    self      = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ---------- EC2 instances ----------
locals {
  node_count = 3
  subnets    = slice(data.aws_subnets.default.ids, 0, local.node_count)
}

resource "aws_instance" "node" {
  count                  = local.node_count
  ami                    = var.ami_id
  instance_type          = var.instance_type
  subnet_id              = local.subnets[count.index]
  vpc_security_group_ids = [aws_security_group.nodes.id]
  key_name               = var.key_name != "" ? var.key_name : null

  root_block_device {
    volume_type = "gp3"
    volume_size = 20
  }

  user_data = templatefile("${path.module}/user-data.sh.tftpl", {
    node_id = "node-${count.index}"
    peers   = join(",", [for i in range(local.node_count) : i == count.index ? "" : "node-${i}.internal:7070" if true])
  })

  tags = {
    Name = "nimbus-node-${count.index}"
    Role = "nimbus-kv"
  }
}

# ---------- ALB ----------
resource "aws_lb" "front" {
  name               = "nimbus-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = local.subnets
}

resource "aws_lb_target_group" "nodes" {
  name     = "nimbus-tg"
  port     = 7070
  protocol = "HTTP"
  vpc_id   = data.aws_vpc.default.id

  health_check {
    path                = "/healthz"
    healthy_threshold   = 2
    unhealthy_threshold = 2
    interval            = 10
    timeout             = 3
    matcher             = "200"
  }
}

resource "aws_lb_target_group_attachment" "nodes" {
  count            = local.node_count
  target_group_arn = aws_lb_target_group.nodes.arn
  target_id        = aws_instance.node[count.index].id
  port             = 7070
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.front.arn
  port              = 80
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.nodes.arn
  }
}

output "alb_dns" {
  value = aws_lb.front.dns_name
}
