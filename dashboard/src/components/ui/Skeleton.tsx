import React from 'react';

export interface SkeletonProps {
  width?: string | number;
  height?: string | number;
  className?: string;
}

export const Skeleton: React.FC<SkeletonProps> = ({
  width = '100%',
  height = 14,
  className = '',
}) => (
  <div
    className={`skeleton ${className}`.trim()}
    style={{ width, height }}
    aria-hidden="true"
  />
);
