import PageBreadcrumb from "../common/PageBreadCrumb";

type ProductDrawerSectionHeadingProps = {
  title: string;
  label?: string;
};

export default function ProductDrawerSectionHeading({
  title,
  label,
}: ProductDrawerSectionHeadingProps) {
  const displayLabel = label?.trim();

  return (
    <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1">
      <PageBreadcrumb pageTitle={title} variant="page" align="left" textSize="xl" />
      {/* {displayLabel && (
        <span className="text-base font-bold text-green-500 sm:text-lg lg:text-lg 2xl:text-xl">
          {displayLabel.startsWith("(") && displayLabel.endsWith(")")
            ? displayLabel
            : `(${displayLabel})`}
        </span>
      )} */}
    </div>
  );
}
