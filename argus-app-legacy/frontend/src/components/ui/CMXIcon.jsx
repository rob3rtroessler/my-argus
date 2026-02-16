// CMX Eye Icon - Monochrome or multicolor version for inline use
// Based on the CMX logo at /public/assets/brand/codametrix.svg

const CMXIcon = ({ size = 16, color = '#495057', multicolor = false, className = '', style = {} }) => {
  // Original CMX brand colors
  const colors = multicolor ? {
    purple: '#973DDA',
    coral: '#FE6E4E',
    gold: '#CFC17F',
    lilac: '#DBACFF',
  } : {
    purple: color,
    coral: color,
    gold: color,
    lilac: color,
  };

  return (
    <svg 
      width={size} 
      height={size * 0.724} // Maintain aspect ratio (423/584)
      viewBox="0 0 584 423" 
      fill="none" 
      xmlns="http://www.w3.org/2000/svg"
      className={className}
      style={{ display: 'inline-block', verticalAlign: 'middle', ...style }}
    >
      <g clipPath="url(#clip0_269_1077)">
        <path d="M221.185 362.75L253.69 401.281V422.098H210.639C96.1273 422.098 1.12078 329.318 0.00209861 213.131C-1.11658 95.8094 92.6089 0 207.977 0H303.48L336.03 38.5947L336.165 59.4392H210.251C128.253 59.4392 59.8334 125.506 58.5884 208.701C57.3163 293.369 124.825 362.659 207.977 362.659L221.185 362.75Z" fill={colors.purple}/>
        <path d="M369.024 295.767V316.621H209.378C152.172 316.621 104.375 269.119 105.35 211.09C106.162 163.267 139.009 123.235 183.008 112.195L212.95 147.687V168.595H208.629C184.992 168.595 164.838 187.215 163.945 211.181C163.007 236.374 182.935 257.182 207.564 257.182H336.474L369.024 295.767Z" fill={colors.coral}/>
        <path d="M245.323 146.284L212.701 109.172H374.774C431.98 109.172 479.777 156.674 478.802 214.703C477.99 262.526 445.143 302.557 401.144 313.598L400.82 290.309L371.202 257.198H375.523C399.16 257.198 419.314 238.578 420.207 214.612C421.145 189.419 401.217 168.611 376.588 168.611H245.251L245.323 146.284Z" fill={colors.gold}/>
        <path d="M253.606 362.75L289.656 401.281V422.098H372.456C486.967 422.098 581.974 329.318 583.093 213.131C584.211 95.8094 490.486 0 375.118 0H332.869L368.875 38.5947L368.739 59.4392H372.835C454.832 59.4392 523.252 125.506 524.497 208.701C525.769 293.369 458.261 362.659 375.109 362.659L253.597 362.75H253.606Z" fill={colors.lilac}/>
      </g>
      <defs>
        <clipPath id="clip0_269_1077">
          <rect width="583.102" height="422.098" fill="white"/>
        </clipPath>
      </defs>
    </svg>
  );
};

export default CMXIcon;
