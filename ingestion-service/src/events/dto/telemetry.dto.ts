export interface TelemetryMetadataDto {
  clientIp: string;
  userAgent?: string;
  sdkVersion: string;
}

export interface TelemetryEventDto {
  eventId: string;
  userId: string;
  eventType: 'click' | 'impression' | 'purchase' | 'page_view' | 'heart_beat' | 'system_error';
  timestamp: number; // Unix epoch milliseconds
  payload: Record<string, any>;
  metadata?: TelemetryMetadataDto; // Injected during validation/ingestion
}
