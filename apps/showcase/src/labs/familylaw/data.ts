/**
 * Demo data for the Family Law Case Manager: one invented couple dividing
 * their money on divorce, in England and Wales. No real person, case or
 * account is used.
 *
 * LAW holds short summaries written for this demo, each with a link to the
 * official page. It is not the text of the rules, and it holds no judgments:
 * the National Archives requires a licence for AI services built on those.
 */

export type Party = "Alex" | "Sam" | "Joint";

export const CASE = {
  name: "Morgan and Morgan (invented)",
  you: "Alex",
  other: "Sam",
  court: "Family Court, demo hearing centre",
  issued: "2027-01-05",
  /** The date the demo opens on. It can be changed on the page. */
  today: "2027-03-10",
  hearing: "2027-04-01",
  child: "One child, aged 11, who lives with each parent in turn",
};

// ---------------------------------------------------------------- bank statements (whole pence)

export interface Txn {
  date: string;
  text: string;
  pence: number;
}

export interface Statement {
  /** Month covered, YYYY-MM. */
  month: string;
  opening: number;
  closing: number;
  txns: Txn[];
}

export const STATEMENT_ACCOUNT = { holder: "Sam" as Party, name: "Sam's current account ending 2207", listed: ["2207", "5530"] };

const SPEND = [142055, 151210, 138890, 149975, 160340, 155120, 147665, 139980, 158230, 171545, 144510, 146020];
const SAVER: Record<string, number> = { "2026-05": 150000, "2026-06": 200000, "2026-08": 250000, "2026-10": 250000, "2026-11": 250000, "2026-12": 250000 };

/** Twelve months, then one is taken out and one closing balance is altered, so the checks have something to find. */
function buildStatements(): Statement[] {
  let balance = 1420000;
  const out: Statement[] = [];
  SPEND.forEach((spend, i) => {
    const month = `${i < 11 ? 2026 : 2027}-${String(((i + 1) % 12) + 1).padStart(2, "0")}`;
    const txns: Txn[] = [
      { date: `${month}-01`, text: "SALARY", pence: 385000 },
      { date: `${month}-03`, text: "JOINT BILLS ACCOUNT 5530", pence: -165000 },
      { date: `${month}-20`, text: "CARD PAYMENTS", pence: -spend },
    ];
    if (SAVER[month]) txns.push({ date: `${month}-24`, text: "TRANSFER SM SAVER 8841", pence: -SAVER[month] });
    if (month === "2026-07") txns.push({ date: `${month}-15`, text: "CASH WITHDRAWAL", pence: -90000 });
    const opening = balance;
    balance += txns.reduce((s, t) => s + t.pence, 0);
    out.push({ month, opening, closing: balance, txns });
  });
  // November's page is misread by £400: its lines no longer add up to its closing balance.
  const nov = out.find((s) => s.month === "2026-11")!;
  nov.txns.find((t) => t.text === "CARD PAYMENTS")!.pence += 40000;
  return out.filter((s) => s.month !== "2026-09");
}

export const STATEMENTS = buildStatements();

// ---------------------------------------------------------------- assets

/** A: valued by an agreed expert. B: independent document. C: price guide. D: indirect. E: no value evidence. */
export type Grade = "A" | "B" | "C" | "D" | "E";

export interface Asset {
  id: string;
  label: string;
  owner: Party;
  kind: "property" | "cash" | "item" | "debt" | "pension";
  /** Pounds; negative for a debt; null when nothing supports a figure. */
  value: number | null;
  grade: Grade;
  evidence: string;
  note?: string;
}

export const HOME = { appraisals: [625000, 640000, 655000], mortgage: 212400, saleCostPct: 2 };

export const ASSETS: Asset[] = [
  { id: "isa", label: "ISA", owner: "Alex", kind: "cash", value: 38200, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "alex-current", label: "Current account ending 7719", owner: "Alex", kind: "cash", value: 4310, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "car", label: "Family car", owner: "Alex", kind: "item", value: 11500, grade: "C", evidence: "Printed price guide" },
  { id: "ring", label: "Engagement ring", owner: "Alex", kind: "item", value: 6800, grade: "D", evidence: "Photo and insurance schedule", note: "Insurance shows the cost of replacing it. The price it would sell for is usually lower." },
  { id: "parent-loan", label: "Loan from Alex's parent", owner: "Alex", kind: "debt", value: -10000, grade: "E", evidence: "Alex's word only", note: "No written agreement or repayments shown. The court may ask whether it really has to be repaid." },
  { id: "sam-current", label: "Current account ending 2207", owner: "Sam", kind: "cash", value: STATEMENTS[STATEMENTS.length - 1].closing / 100, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "sam-savings", label: "Fixed savings", owner: "Sam", kind: "cash", value: 22000, grade: "B", evidence: "Statement, 31 January 2027" },
  { id: "sam-card", label: "Credit card", owner: "Sam", kind: "debt", value: -7250, grade: "B", evidence: "Statement, 28 January 2027" },
  { id: "watch", label: "Wristwatch", owner: "Sam", kind: "item", value: null, grade: "E", evidence: "Photo only", note: "A photo shows that an item exists. It cannot show whether it is genuine or what it is worth." },
  { id: "saver-8841", label: "Account ending 8841", owner: "Sam", kind: "cash", value: null, grade: "E", evidence: "Seen on Sam's statements", note: "Not listed in Sam's Form E. Ask about it." },
  { id: "alex-pension", label: "Workplace pension", owner: "Alex", kind: "pension", value: 61000, grade: "B", evidence: "Transfer value letter" },
  { id: "sam-pension", label: "Workplace pension", owner: "Sam", kind: "pension", value: 248000, grade: "B", evidence: "Transfer value letter" },
];

// ---------------------------------------------------------------- documents

export type Section = "Preliminary" | "Applications and orders" | "Statements" | "Expert reports" | "Other";

export type DocKind =
  | "case summary" | "issues" | "chronology" | "position statement" | "asset schedule" | "application" | "order" | "form e"
  | "statement" | "questionnaire" | "valuation" | "bank statements" | "messages" | "settlement letter" | "photographs" | "pension letter";

export interface CaseDoc {
  id: string;
  title: string;
  kind: DocKind;
  section: Section;
  date: string;
  pages: number;
  from: Party | "Court";
  /** In the draft bundle when the demo opens. */
  include: boolean;
  text: string;
}

export const DOCS: CaseDoc[] = [
  { id: "d01", title: "Case summary (ES1)", kind: "case summary", section: "Preliminary", date: "2027-03-08", pages: 4, from: "Joint", include: true, text: "Draft joint case summary. Neither party has a lawyer. Married in June 2012, separated in February 2026. Both work. One child aged 11. The main issues are whether the home is sold, how pensions are treated, and an account ending 8841." },
  { id: "d02", title: "Asset schedule (ES2)", kind: "asset schedule", section: "Preliminary", date: "2027-03-08", pages: 3, from: "Joint", include: true, text: "Draft joint schedule of assets, debts and pensions. The home, cash and pensions are listed. The ring, the wristwatch, the account ending 8841 and the loan from Alex's parent have no agreed value." },
  { id: "d03", title: "Chronology", kind: "chronology", section: "Preliminary", date: "2027-03-06", pages: 12, from: "Alex", include: true, text: "Alex's draft chronology. June 2012 marriage. March 2014 bought the family home with a mortgage. 2015 child born. February 2026 separation. November 2026 mediation information meeting. January 2027 Form A issued." },
  { id: "d04", title: "Statement of issues", kind: "issues", section: "Preliminary", date: "2027-03-07", pages: 2, from: "Alex", include: true, text: "Alex's draft statement of issues. Should the home be sold or transferred to Alex? How should the difference in pensions be dealt with? What is the account ending 8841? Is the loan from Alex's parent a debt that must be repaid?" },
  { id: "d05", title: "Form A", kind: "application", section: "Applications and orders", date: "2027-01-04", pages: 12, from: "Alex", include: true, text: "Alex's application for a financial order, issued on 5 January 2027. It asks for orders about property, a lump sum and pension sharing. It confirms that a mediation information meeting took place." },
  { id: "d06", title: "Notice of first appointment", kind: "order", section: "Applications and orders", date: "2027-01-08", pages: 2, from: "Court", include: true, text: "The first appointment is listed for 1 April 2027 at 10am. Both parties must attend. Financial statements must be exchanged at least 35 days before the hearing." },
  { id: "d07", title: "Alex's Form E", kind: "form e", section: "Statements", date: "2027-02-22", pages: 28, from: "Alex", include: true, text: "Alex's financial statement. Net income £2,480 a month. ISA £38,200, current account £4,310, a car, an engagement ring and a pension of £61,000. Says £10,000 is owed to a parent. Wants to stay in the home until the child is 18." },
  { id: "d08", title: "Sam's Form E", kind: "form e", section: "Statements", date: "2027-02-23", pages: 31, from: "Sam", include: true, text: "Sam's financial statement. Net income £3,850 a month. Lists the current account ending 2207, fixed savings of £22,000, a credit card debt of £7,250 and a pension of £248,000. Says the home should be sold and the money divided. Does not list an account ending 8841." },
  { id: "d09", title: "Three estate agents' appraisals", kind: "valuation", section: "Expert reports", date: "2027-02-15", pages: 9, from: "Joint", include: true, text: "Three local estate agents appraised the family home at £625,000, £640,000 and £655,000. These are marketing appraisals, not a surveyor's valuation. A single joint expert could be instructed if a value cannot be agreed." },
  { id: "d10", title: "Pension transfer value letters", kind: "pension letter", section: "Other", date: "2027-01-25", pages: 6, from: "Joint", include: true, text: "Pension providers' letters. Alex's workplace pension has a transfer value of £61,000. Sam's workplace pension has a transfer value of £248,000." },
  { id: "d11", title: "Sam's bank statements", kind: "bank statements", section: "Other", date: "2027-02-23", pages: 34, from: "Sam", include: true, text: "Sam's current account statements from February 2026 to January 2027, attached to Form E. The statement for September 2026 is missing. There are transfers to an account ending 8841." },
  { id: "d12", title: "WhatsApp messages with Sam", kind: "messages", section: "Other", date: "2026-10-14", pages: 46, from: "Alex", include: true, text: "Exported messages between Alex and Sam, March to October 2026, mostly about school pick-ups and household bills. On 2 October 2026 Sam wrote: 'I have put some money aside for a deposit.'" },
  { id: "d13", title: "Sam's settlement offer, without prejudice", kind: "settlement letter", section: "Other", date: "2027-02-10", pages: 2, from: "Sam", include: true, text: "A letter marked without prejudice, with a settlement offer. The judge deciding the case at a final hearing must not see it." },
  { id: "d14", title: "Photos of ring and wristwatch", kind: "photographs", section: "Other", date: "2027-01-30", pages: 5, from: "Alex", include: false, text: "Photos of an engagement ring and a wristwatch, with a page from the home insurance schedule that lists the ring at £6,800." },
];

// ---------------------------------------------------------------- law library

export interface LawEntry {
  id: string;
  title: string;
  ref: string;
  url: string;
  text: string;
  /** False when the official page could not be read; shown on the page. */
  checked: boolean;
}

export const LAW_CHECKED = "31 December 2026";

const FPR = "https://www.justice.gov.uk/courts/procedure-rules/family";
const GUIDE = "https://www.judiciary.uk/wp-content/uploads/2026/03/FRC-Guide-Final-Clean.docx";
const AI_GUIDE = "https://www.judiciary.uk/guidance-and-resources/use-of-ai-in-courts-and-tribunals-by-people-without-legal-representation/";

export const LAW: LawEntry[] = [
  { id: "l01", title: "Form E: when to exchange", ref: "FPR 9.14", url: `${FPR}/parts/part_09`, checked: true, text: "Both parties exchange financial statements (Form E) at the same time, at least 35 days before the first appointment. Attach only the documents the form requires, and any needed to explain it." },
  { id: "l02", title: "Documents before the first appointment", ref: "FPR 9.14", url: `${FPR}/parts/part_09`, checked: true, text: "At least 14 days before the first appointment, each party files and serves a statement of issues, a chronology, a questionnaire asking for further information, and Form G saying whether the hearing can be used to discuss settlement. The questionnaire should be no longer than 4 pages." },
  { id: "l03", title: "How days are counted", ref: "FPR 2.9", url: `${FPR}/parts/part_02`, checked: true, text: "Court time limits in days use clear days. The day the period starts is not counted, and nor is the day of the hearing. If the period is 7 days or less, weekends and bank holidays are not counted." },
  { id: "l04", title: "Length of the wait for a first hearing", ref: "FPR 9.12", url: `${FPR}/parts/part_09`, checked: true, text: "On the standard route, the court fixes a first appointment 12 to 16 weeks after the application is filed." },
  { id: "l05", title: "Offers and the settlement hearing", ref: "FPR 9.17", url: `${FPR}/parts/part_09`, checked: true, text: "The FDR is a settlement hearing. The applicant files details of all offers at least 7 days before it. The judge who hears the FDR cannot decide the case later, so both sides can speak openly." },
  { id: "l06", title: "Open proposals", ref: "FPR 9.27A and 9.28", url: `${FPR}/parts/part_09`, checked: true, text: "If the FDR does not settle the case, each party files an open proposal within 21 days, unless the court sets another date. Before a final hearing the applicant files an open statement of the orders sought at least 14 days before, and the respondent files theirs within 7 days after that." },
  { id: "l07", title: "Costs estimates", ref: "FPR 9.27", url: `${FPR}/parts/part_09`, checked: true, text: "Each party files and serves an estimate of costs (Form H) at least 1 day before every hearing." },
  { id: "l08", title: "Who pays the costs", ref: "FPR 28.3", url: `${FPR}/parts/part_28`, checked: true, text: "In a financial remedy case each side normally pays its own costs. The court can order otherwise because of a party's conduct, including an unreasonable refusal to attend a mediation meeting or to negotiate." },
  { id: "l09", title: "Settling outside court", ref: "FPR Part 3 and PD9A", url: `${FPR}/practice_directions/pd_part_09a`, checked: true, text: "Before applying, attend a mediation information meeting (MIAM) unless an exemption applies. Each party also files Form FM5 with its views on settling outside court. PD9A says 7 working days before the hearing." },
  { id: "l10", title: "What a bundle contains", ref: "PD27A", url: `${FPR}/practice_directions/pd_part_27a`, checked: true, text: "A money case bundle has five sections in this order: preliminary documents, applications and orders, statements including Forms E, expert reports, and other documents. It is one searchable PDF of up to 350 pages, with one run of page numbers and a linked index." },
  { id: "l11", title: "What to leave out of a bundle", ref: "PD27A", url: `${FPR}/practice_directions/pd_part_27a`, checked: true, text: "Leave these out unless the court asks for them or they are needed: letters, emails, texts, WhatsApp messages, social media, recordings, bank and credit card statements, contact notes and photographs. Settlement letters marked without prejudice also stay out." },
  { id: "l12", title: "Page limits for each document", ref: "PD27A", url: `${FPR}/practice_directions/pd_part_27a`, checked: true, text: "Page limits: case summary 6, statement of issues 2, chronology 10, reading list 1, witness statement 25, expert report 40. In money cases a position statement is limited to 6 pages for a first appointment, 12 for an FDR and 15 for a final hearing." },
  { id: "l13", title: "Bundle dates and who prepares it", ref: "PD27A", url: `${FPR}/practice_directions/pd_part_27a`, checked: true, text: "Agree the bundle contents 7 working days before the hearing and file it 5 working days before. Preliminary documents go in by 11am on the working day before. The applicant normally prepares it. If the applicant has no lawyer and the respondent does, the respondent's lawyer prepares it." },
  { id: "l14", title: "Joint summaries ES1 and ES2", ref: "Financial Remedies Guide", url: GUIDE, checked: true, text: "The parties prepare a joint case summary (ES1) and a joint asset schedule (ES2) for each hearing. People without lawyers must prepare them too." },
  { id: "l15", title: "Express pilot for smaller cases", ref: "PD36ZH", url: `${FPR}/practice-direction-36zh-pilot-scheme-express-financial-remedy-procedure`, checked: true, text: "Selected courts run a quicker route when net assets are under £250,000, not counting pensions, for applications filed up to 2 April 2027. Form E is due 28 days after issue. Where a home's value is not agreed, use the average of three estate agents' appraisals or one joint expert." },
  { id: "l16", title: "Duty of full disclosure", ref: "Financial Remedies Guide", url: GUIDE, checked: true, text: "Each party must give full and frank details of their finances, including anything that harms their own case. The duty lasts until the final order, so tell the other side about changes." },
  { id: "l17", title: "What the court considers", ref: "Matrimonial Causes Act 1973, s.25", url: "https://www.legislation.gov.uk/ukpga/1973/18/section/25", checked: false, text: "The welfare of any child under 18 comes first. The court then looks at income and resources, needs, the standard of living, ages and length of the marriage, disability, contributions, conduct if it would be unfair to ignore it, and lost benefits such as pensions. There is no formula." },
  { id: "l18", title: "Which property is shared", ref: "Standish v Standish [2025] UKSC 26", url: "https://supremecourt.uk/cases/press-summary/uksc-2024-0089", checked: true, text: "The sharing principle applies to matrimonial property. Other property can become matrimonial if the couple treated it as shared over time. A transfer made to save tax does not normally do that." },
  { id: "l19", title: "Using AI to prepare a case", ref: "Judges' guidance, 14 December 2026", url: AI_GUIDE, checked: true, text: "You are responsible for everything you give the court, even if AI helped. Check every case and rule. Do not put private information into AI tools, because that can risk contempt of court. A witness statement must be in the witness's own words. Keep a record of how you used AI." },
  { id: "l20", title: "Divorce does not end money claims", ref: "GOV.UK, money and property when you divorce", url: "https://www.gov.uk/money-property-when-relationship-ends", checked: true, text: "A divorce ends the marriage only. It does not end financial claims. That takes a financial order from the court, even when everything is agreed." },
  { id: "l21", title: "Court fees", ref: "EX50, updated 18 December 2026", url: "https://www.gov.uk/government/publications/fees-in-the-civil-and-family-courts-main-fees-ex50/family-court-fees-ex50", checked: true, text: "Court fees: divorce £628, contested financial order £321, consent order £62. Help with Fees can reduce them for people on a low income." },
];

export const REVIEW_LINKS = [
  { label: "Find a solicitor", by: "The Law Society", url: "https://solicitors.lawsociety.org.uk", note: "Paid. Ask for a fixed fee for a one-off review." },
  { label: "Find a barrister directly", by: "Direct Access Portal", url: "https://www.directaccessportal.co.uk", note: "Paid. You can instruct a barrister without a solicitor." },
  { label: "Check if you can get legal aid", by: "GOV.UK", url: "https://www.gov.uk/check-legal-aid", note: "Mainly for people with evidence of domestic abuse." },
  { label: "Free barrister", by: "Advocate", url: "https://weareadvocate.org.uk", note: "Free for people who can't afford one. Apply early." },
  { label: "Help on the day", by: "Support Through Court", url: "https://supportthroughcourt.org", note: "Free practical and emotional support. Not legal advice." },
  { label: "Plain guides", by: "Advicenow", url: "https://www.advicenow.org.uk", note: "Free guides for people without a lawyer." },
];
