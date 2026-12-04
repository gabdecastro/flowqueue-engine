import { ApiProperty, ApiPropertyOptional } from '@nestjs/swagger';
import { Type } from 'class-transformer';
import {
  ArrayMinSize,
  IsArray,
  IsIn,
  IsInt,
  IsNotEmpty,
  IsObject,
  IsOptional,
  IsString,
  Max,
  Min,
  ValidateNested,
} from 'class-validator';
import { JobPriority } from '../../domain/entities/job.entity';

export class EnqueueJobDto {
  @ApiProperty({ example: 'scholarship.evaluate-income' })
  @IsString()
  @IsNotEmpty()
  type!: string;

  @ApiProperty({ example: 'applicant-98765-stage-1' })
  @IsString()
  @IsNotEmpty()
  idempotencyKey!: string;

  @ApiProperty({ example: { applicantId: '98765', documents: 3 } })
  @IsObject()
  payload!: Record<string, unknown>;

  @ApiPropertyOptional({ enum: ['HIGH', 'NORMAL', 'LOW'], default: 'NORMAL' })
  @IsOptional()
  @IsIn(['HIGH', 'NORMAL', 'LOW'])
  priority?: JobPriority;

  @ApiPropertyOptional({ example: 4, minimum: 1, maximum: 10 })
  @IsOptional()
  @IsInt()
  @Min(1)
  @Max(10)
  maxAttempts?: number;
}

export class BulkIngestDto {
  @ApiProperty({ example: 'receita-federal-csv-import' })
  @IsString()
  @IsNotEmpty()
  source!: string;

  @ApiProperty({ type: [EnqueueJobDto] })
  @IsArray()
  @ArrayMinSize(1)
  @ValidateNested({ each: true })
  @Type(() => EnqueueJobDto)
  items!: EnqueueJobDto[];

  @ApiPropertyOptional({ example: 500, minimum: 1, maximum: 5000 })
  @IsOptional()
  @IsInt()
  @Min(1)
  @Max(5000)
  chunkSize?: number;
}

export class BatchLookupJobsDto {
  @ApiProperty({ type: [String], example: ['job-id-1', 'job-id-2'] })
  @IsArray()
  @ArrayMinSize(1)
  @IsString({ each: true })
  jobIds!: string[];
}
