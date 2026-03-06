/**
 * Ví dụ sử dụng React Native SDK
 *
 * Cài đặt package:
 *   // Trong package.json của app React Native:
 *   "dependencies": {
 *     "@butl/collector": "file:../../crm-3/pkg/collector-rn"
 *   }
 *
 * Sau đó chạy: npm install
 */

import React, { useEffect } from 'react';
import { Button, View } from 'react-native';
import { Collector } from '@butl/collector';

// ─── BƯỚC 1: Khởi tạo SDK trong App.tsx (gọi 1 lần duy nhất) ───────────────
Collector.init({
    host: 'https://ingest.butl.io',
    projectId: 'butl',       // Tên project
    source: 'mobile_ios',    // hoặc 'mobile_android'
});

// ─── BƯỚC 2: Sử dụng bất cứ đâu trong app ──────────────────────────────────
export default function App() {

    // Ví dụ: Gửi event khi người dùng mở app
    useEffect(() => {
        Collector.send('activity', {
            action: 'app_open',
            screen: 'home',
        }).catch(console.error);
    }, []);

    // Ví dụ: Gửi thông tin Lead khi người dùng điền form
    const handleSubmitLead = async () => {
        await Collector.send('lead', {
            name: 'Nguyen Van A',
            email: 'a@example.com',
            phone: '0901234567',
            source_campaign: 'facebook_ads',
        });
    };

    // Ví dụ: Gửi thông tin Order
    const handlePlaceOrder = async () => {
        await Collector.send('order', {
            order_id: 'ORD-001',
            amount: 599000,
            currency: 'VND',
            items: [{ sku: 'PROD-A', qty: 2 }],
        });
    };

    return (
        <View>
            <Button title="Đăng ký Lead" onPress={handleSubmitLead} />
            <Button title="Đặt hàng" onPress={handlePlaceOrder} />
        </View>
    );
}
