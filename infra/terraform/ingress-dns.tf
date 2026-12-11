provider "aws" {
  alias                   = "dns"
  region                  = "us-east-1"
  profile                 = try(var.public_dns.profile, null)
  skip_metadata_api_check = true
}

resource "aws_route53_health_check" "public_ingress" {
  for_each          = var.public_dns == null ? {} : local.ingress_endpoints
  provider          = aws.dns
  ip_address        = each.value
  port              = 443
  type              = "TCP"
  request_interval  = 10
  failure_threshold = 3

  tags = {
    Name = "memoryplanet-${var.environment}-ingress-${each.key}"
  }
}

resource "aws_route53_record" "public_ingress" {
  for_each = aws_route53_health_check.public_ingress
  provider = aws.dns

  zone_id         = var.public_dns.zone_id
  name            = var.public_dns.host
  type            = "A"
  ttl             = 30
  records         = [local.ingress_endpoints[each.key]]
  set_identifier  = "selectel-ru6-${each.key}"
  health_check_id = each.value.id

  multivalue_answer_routing_policy = true
}
