/**
 * Partitions large payloads into bounded chunks for MongoDB bulkWrite
 * and BullMQ addBulk operations, preventing event-loop starvation and
 * BSON 16MB document size violations.
 */
export class BatchChunkerService {
  public chunk<T>(items: readonly T[], chunkSize: number): T[][] {
    if (chunkSize <= 0) {
      throw new Error('chunkSize must be a positive integer.');
    }

    const chunks: T[][] = [];
    for (let i = 0; i < items.length; i += chunkSize) {
      chunks.push(items.slice(i, i + chunkSize));
    }
    return chunks;
  }
}
