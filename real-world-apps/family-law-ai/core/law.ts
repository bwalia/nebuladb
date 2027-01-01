/**
 * Short summaries written for this demo, each with a link to the official page.
 * They are not the text of the rules, and there are no judgments here.
 */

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
