import React, { useMemo } from 'react';
import { generateQrMatrix } from '../../lib/qr.js';

export interface QrCodeProps {
  value: string;
  size?: number;
  label?: string;
}

export const QrCode: React.FC<QrCodeProps> = ({ value, size = 128, label }) => {
  const matrix = useMemo(() => generateQrMatrix(value || 'http://localhost:8080'), [value]);
  const n = matrix.length;
  const quiet = 2;
  const total = n + quiet * 2;

  return (
    <div className="qr-frame" title={label || value}>
      <svg
        width={size}
        height={size}
        viewBox={`0 0 ${total} ${total}`}
        role="img"
        aria-label={label || `QR code for ${value}`}
        shapeRendering="crispEdges"
      >
        <rect width={total} height={total} fill="#ffffff" />
        {matrix.map((row, r) =>
          row.map((dark, c) =>
            dark ? <rect key={`${r}-${c}`} x={c + quiet} y={r + quiet} width={1} height={1} fill="#11101a" /> : null
          )
        )}
      </svg>
    </div>
  );
};
