import React, { useEffect } from 'react';

export interface DrawerProps {
  open: boolean;
  onClose: () => void;
  eyebrow?: string;
  title: string;
  children: React.ReactNode;
  footer?: React.ReactNode;
}

export const Drawer: React.FC<DrawerProps> = ({
  open,
  onClose,
  eyebrow,
  title,
  children,
  footer,
}) => {
  useEffect(() => {
    if (!open) return undefined;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [open, onClose]);

  return (
  <>
    <div
      className={`drawer-backdrop ${open ? 'open' : ''}`}
      onClick={onClose}
      aria-hidden="true"
    />
    <aside
      className={`drawer ${open ? 'open' : ''}`}
      role="dialog"
      aria-modal={open}
      aria-hidden={!open}
      aria-label={title}
    >
      <div className="drawer-head">
        <div>
          {eyebrow && (
            <div className="eyebrow" style={{ margin: '0 0 3px' }}>
              {eyebrow}
            </div>
          )}
          <strong style={{ fontSize: 14 }}>{title}</strong>
        </div>
        <button type="button" className="icon-btn" onClick={onClose} aria-label="Close drawer">
          ✕
        </button>
      </div>
      <div className="drawer-body">{children}</div>
      {footer}
    </aside>
  </>
  );
};
