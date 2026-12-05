// Normalise Arabic/English text so "مول مصر" / "Mall of Egypt" match regardless of tashkeel, case, spacing.
export function normalize(s) {
  return String(s || '')
    .normalize('NFKC')
    .replace(/[\u200b-\u200f\u202a-\u202e\u2060\ufeff]/g, '')
    .replace(/[\u064b-\u065f\u0670\u06d6-\u06ed\u0640]/g, '') // tashkeel + tatweel
    .replace(/[أإآٱ]/g, 'ا')
    .replace(/ى/g, 'ي')
    .replace(/ة/g, 'ه')
    .replace(/[\u0660-\u0669]/g, (d) => String(d.charCodeAt(0) - 0x660))
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, ' ')
    .trim();
}
const PATTERNS = [/(^| )مول ?مصر( |$)/, /(^| )mall ?of ?egypt( |$)/];
export function matches(text) {
  const n = normalize(text);
  if (!n) return false;
  return PATTERNS.some((p) => p.test(n)) || n.includes('مول مصر') || n.includes('mallofegypt') || n.includes('mall of egypt');
}

export function matchesKeywords(text, keywords) {
  const n = normalize(text);
  if (!n) return false;
  const nn = n.replace(/ /g, '');
  for (const kw of keywords || []) {
    const k = normalize(kw);
    if (!k) continue;
    if (n.includes(k) || nn.includes(k.replace(/ /g, ''))) return true;
  }
  return false;
}
