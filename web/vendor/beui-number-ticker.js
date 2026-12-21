// Framework-free adaptation of beUI NumberTicker.
// Copyright (c) 2026 Saurabh Chauhan. See beui-LICENSE.txt.
// https://github.com/starc007/ui-components/blob/main/components/motion/number-ticker.tsx
const DIGIT_HEIGHT_EM = 1.1;
const DIGITS = Array.from({length:10}, (_, n) => n);

export function createNumberTicker(container) {
  const accessible = document.createElement('span');
  accessible.className = 'sr-only';
  const strip = document.createElement('span');
  strip.className = 'ticker-strip';
  strip.setAttribute('aria-hidden','true');
  container.replaceChildren(accessible,strip);
  const slots = new Map();
  return value => {
    // Preserve digit columns by place value across changes.
    const text = new Intl.NumberFormat('en').format(value);
    accessible.textContent = text;
    const glyphs = text.split('').map((char,i) => ({char,key:'g-'+(text.length-1-i)}));
    const active = new Set();
    for (const [i,{char,key}] of glyphs.entries()) {
      const isDigit = /\d/.test(char);
      let slot = slots.get(key);
      if (!slot || slot.isDigit!==isDigit) {
        slot?.node.remove();
        const node = document.createElement('span');
        slot = {node,isDigit,visible:null,column:null};
        if (isDigit) {
          node.className = 'ticker-digit';
          node.style.setProperty('--digit-height',DIGIT_HEIGHT_EM+'em');
          const baseline = document.createElement('span');
          baseline.className = 'ticker-baseline';
          baseline.textContent = '0';
          node.append(baseline);
          const column = document.createElement('span');
          column.className = 'ticker-column';
          for (const digit of DIGITS) {
            const glyph = document.createElement('span');
            glyph.textContent=String(digit);
            column.append(glyph);
          }
          slot.column=column;
          slot.column.style.translate='0 '+(-Number(char)*DIGIT_HEIGHT_EM)+'em';
          node.append(column);
        }
        slots.set(key,slot);
      }
      if (slot.column) slot.column.style.translate='0 '+(-Number(char)*DIGIT_HEIGHT_EM)+'em';
      else slot.node.textContent=char;
      if (strip.children[i]!==slot.node) strip.insertBefore(slot.node,strip.children[i]??null);
      active.add(key);
    }
    for (const [key,slot] of slots) if(!active.has(key)){slot.node.remove();slots.delete(key);}
  };
}
