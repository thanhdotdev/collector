/**
 * Ingest SDK cho React Native
 *
 * Cấu hình qua IngestSDK.init() một lần khi khởi động app:
 *   IngestSDK.init({ host, projectId, source })
 *
 * Sau đó gọi send bất cứ đâu:
 *   IngestSDK.send('lead', { name: 'Nguyen Van A' })
 */

interface IngestConfig {
    /** URL server ingestion. Ví dụ: 'https://ingest.butl.io' */
    host: string;
    /** ID của dự án. Ví dụ: 'butl', 'bship' */
    projectId: string;
    /** Nguồn gửi dữ liệu. Ví dụ: 'mobile_ios', 'mobile_android' */
    source: string;
}

interface IngestPayload {
    project_id: string;
    source: string;
    resource_type: string;
    data: unknown;
}

let config: IngestConfig | null = null;

/**
 * Khởi tạo SDK — gọi một lần trong App.tsx hoặc index.js
 */
function init(cfg: IngestConfig): void {
    config = cfg;
}

/**
 * Gửi dữ liệu về hệ thống ingestion.
 *
 * @param resourceType - Loại dữ liệu, ví dụ: 'lead', 'order', 'activity'
 * @param data - Dữ liệu thực tế cần gửi
 *
 * @example
 * IngestSDK.send('lead', { name: 'Nguyen Van A', email: 'a@example.com' })
 */
async function send(resourceType: string, data: unknown): Promise<void> {
    if (!config) {
        throw new Error('[IngestSDK] Chưa khởi tạo. Hãy gọi IngestSDK.init() trước.');
    }

    const payload: IngestPayload = {
        project_id: config.projectId,
        source: config.source,
        resource_type: resourceType,
        data,
    };

    const response = await fetch(`${config.host}/api/v1/ingest`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
    });

    if (response.status !== 202) {
        throw new Error(`[IngestSDK] Server trả về lỗi: ${response.status}`);
    }
}

export const Collector = { init, send };
export type { IngestConfig };
