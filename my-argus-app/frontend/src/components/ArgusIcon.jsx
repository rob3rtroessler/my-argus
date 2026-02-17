/**
 * ArgusIcon - Custom SVG icon for the Argus AI helper
 * Supports multiple variants for different states
 * 
 * Variants:
 * - active (default): Normal Argus, AI optimized
 * - inactive: Sleepy/deactivated, manual_init
 * - overridden: X'd out eyes, manual_override
 * - acknowledged: Checkmark eye, ai_acknowledged
 * - running: Rushing to help with arms up, wants_optimization
 */

export default function ArgusIcon({ size = 16, className = '', style = {}, variant = 'active' }) {
  const commonProps = {
    xmlns: "http://www.w3.org/2000/svg",
    viewBox: "0 0 24 24",
    fill: "none",
    width: size,
    height: size,
    className,
    style,
  };

  // Active state - normal Argus (ai_optimized)
  if (variant === 'active') {
    return (
      <svg {...commonProps}>
        <line x1="12" y1="2" x2="12" y2="4.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        <path 
          d="M4 10c0 0 3.5-4.5 8-4.5s8 4.5 8 4.5-3.5 4.5-8 4.5-8-4.5-8-4.5z" 
          stroke="currentColor" 
          strokeWidth="2" 
          fill="none"
          strokeLinejoin="round"
        />
        <circle cx="12" cy="10" r="3" fill="currentColor"/>
        <line x1="4.5" y1="10" x2="1" y2="8.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        <line x1="19.5" y1="10" x2="23" y2="8.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        <line x1="9.5" y1="14.5" x2="7.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="14.5" y1="14.5" x2="16.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="6" y1="20" x2="8.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="15.5" y1="20" x2="18" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
      </svg>
    );
  }

  // Inactive state - sleepy/deactivated (manual_init)
  if (variant === 'inactive') {
    return (
      <svg {...commonProps}>
        {/* Droopy antenna */}
        <path d="M12 2 Q10 3 11 4.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" fill="none" opacity="0.5"/>
        {/* Body */}
        <path 
          d="M4 10c0 0 3.5-4.5 8-4.5s8 4.5 8 4.5-3.5 4.5-8 4.5-8-4.5-8-4.5z" 
          stroke="currentColor" 
          strokeWidth="2" 
          fill="none"
          strokeLinejoin="round"
          opacity="0.5"
        />
        {/* Closed eye (zzz) */}
        <line x1="9" y1="10" x2="15" y2="10" stroke="currentColor" strokeWidth="2" strokeLinecap="round" opacity="0.5"/>
        {/* Arms down */}
        <line x1="4.5" y1="10" x2="2" y2="12" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" opacity="0.5"/>
        <line x1="19.5" y1="10" x2="22" y2="12" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" opacity="0.5"/>
        {/* Legs */}
        <line x1="10" y1="14.5" x2="9" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round" opacity="0.5"/>
        <line x1="14" y1="14.5" x2="15" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round" opacity="0.5"/>
        {/* Feet */}
        <line x1="7.5" y1="20" x2="10" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round" opacity="0.5"/>
        <line x1="14" y1="20" x2="16.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round" opacity="0.5"/>
      </svg>
    );
  }

  // Overridden state - user took control (manual_override)
  if (variant === 'overridden') {
    return (
      <svg {...commonProps}>
        {/* Bent antenna */}
        <path d="M12 2.5 Q13 3 12.5 4.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" fill="none"/>
        {/* Body */}
        <path 
          d="M4 10c0 0 3.5-4.5 8-4.5s8 4.5 8 4.5-3.5 4.5-8 4.5-8-4.5-8-4.5z" 
          stroke="currentColor" 
          strokeWidth="2" 
          fill="none"
          strokeLinejoin="round"
        />
        {/* X'd out eye */}
        <line x1="10" y1="8" x2="14" y2="12" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="14" y1="8" x2="10" y2="12" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        {/* Arms shrugging */}
        <line x1="4.5" y1="10" x2="1.5" y2="7" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        <line x1="19.5" y1="10" x2="22.5" y2="7" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        {/* Legs */}
        <line x1="9.5" y1="14.5" x2="7.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="14.5" y1="14.5" x2="16.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        {/* Feet */}
        <line x1="6" y1="20" x2="8.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="15.5" y1="20" x2="18" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
      </svg>
    );
  }

  // Acknowledged state - AI understood the override (ai_acknowledged)
  if (variant === 'acknowledged') {
    return (
      <svg {...commonProps}>
        {/* Antenna */}
        <line x1="12" y1="2" x2="12" y2="4.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        {/* Body */}
        <path 
          d="M4 10c0 0 3.5-4.5 8-4.5s8 4.5 8 4.5-3.5 4.5-8 4.5-8-4.5-8-4.5z" 
          stroke="currentColor" 
          strokeWidth="2" 
          fill="none"
          strokeLinejoin="round"
        />
        {/* Checkmark eye */}
        <path d="M9.5 10 L11 11.5 L14.5 8" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" fill="none"/>
        {/* Arms */}
        <line x1="4.5" y1="10" x2="1.5" y2="8.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        <line x1="19.5" y1="10" x2="22.5" y2="8.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        {/* Legs */}
        <line x1="9.5" y1="14.5" x2="7.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="14.5" y1="14.5" x2="16.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        {/* Feet */}
        <line x1="6" y1="20" x2="8.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="15.5" y1="20" x2="18" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
      </svg>
    );
  }

  // Running state - rushing to help! (wants_optimization)
  if (variant === 'running') {
    return (
      <svg {...commonProps}>
        {/* Antenna swept back */}
        <path d="M10 3 Q8 2.5 7 3.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" fill="none"/>
        {/* Body tilted forward */}
        <path 
          d="M3 9c0 0 3-4 7.5-4s7.5 4 7.5 4-3 4-7.5 4-7.5-4-7.5-4z" 
          stroke="currentColor" 
          strokeWidth="2" 
          fill="none"
          strokeLinejoin="round"
        />
        {/* Eager eye */}
        <circle cx="10.5" cy="9" r="3" fill="currentColor"/>
        {/* Arms UP ready to help */}
        <line x1="3.5" y1="9" x2="0.5" y2="5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        <line x1="18" y1="9" x2="21" y2="5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
        {/* Hands */}
        <circle cx="0.5" cy="4.5" r="0.8" fill="currentColor"/>
        <circle cx="21.5" cy="4.5" r="0.8" fill="currentColor"/>
        {/* Running legs */}
        <line x1="8" y1="13" x2="4" y2="18" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="13" y1="13" x2="17" y2="16" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        {/* Feet */}
        <line x1="2.5" y1="18" x2="5" y2="18" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        <line x1="16" y1="16" x2="18.5" y2="16" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
        {/* Speed lines */}
        <line x1="20" y1="8" x2="23" y2="8" stroke="currentColor" strokeWidth="1" strokeLinecap="round" opacity="0.5"/>
        <line x1="20" y1="10" x2="22" y2="10" stroke="currentColor" strokeWidth="1" strokeLinecap="round" opacity="0.5"/>
      </svg>
    );
  }

  // Default fallback to active
  return (
    <svg {...commonProps}>
      <line x1="12" y1="2" x2="12" y2="4.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
      <path 
        d="M4 10c0 0 3.5-4.5 8-4.5s8 4.5 8 4.5-3.5 4.5-8 4.5-8-4.5-8-4.5z" 
        stroke="currentColor" 
        strokeWidth="2" 
        fill="none"
        strokeLinejoin="round"
      />
      <circle cx="12" cy="10" r="3" fill="currentColor"/>
      <line x1="4.5" y1="10" x2="1" y2="8.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
      <line x1="19.5" y1="10" x2="23" y2="8.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
      <line x1="9.5" y1="14.5" x2="7.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
      <line x1="14.5" y1="14.5" x2="16.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
      <line x1="6" y1="20" x2="8.5" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
      <line x1="15.5" y1="20" x2="18" y2="20" stroke="currentColor" strokeWidth="2" strokeLinecap="round"/>
    </svg>
  );
}
