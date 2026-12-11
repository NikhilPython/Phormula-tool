import type { ReactNode } from "react";

export default function BusinessOverviewInfoCard({
  title,
  children,
  action,
  className = "",
  headerClassName = "",
  contentClassName = "",
}: {
  title: ReactNode;
  children: ReactNode;
  action?: ReactNode;
  className?: string;
  headerClassName?: string;
  contentClassName?: string;
}) {
  return (
    <section
      className={`relative flex h-full flex-col overflow-hidden rounded-2xl border border-[#E3E8E5] bg-white shadow-[0_12px_34px_rgba(39,49,64,0.055)] transition-all duration-300 ${className}`}
    >
      <div className={`flex min-h-[58px] items-center justify-between gap-3 border-b border-[#E8ECEA] px-5 py-3 ${headerClassName}`}>
        <h2 className="flex min-w-0 items-center text-sm font-bold text-[#37455F] 2xl:text-base">
          {title}
        </h2>
        {action && <div className="shrink-0">{action}</div>}
      </div>

      <div className={`flex-1 p-5 ${contentClassName}`}>{children}</div>
    </section>
  );
}

