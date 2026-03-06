output "vpc_id"             { value = aws_vpc.main.id }
output "private_subnet_ids" { value = aws_subnet.private[*].id }
output "public_subnet_ids"  { value = aws_subnet.public[*].id }
output "msk_sg_id"          { value = aws_security_group.msk.id }
output "redshift_sg_id"     { value = aws_security_group.redshift.id }
output "airflow_sg_id"      { value = aws_security_group.airflow.id }
