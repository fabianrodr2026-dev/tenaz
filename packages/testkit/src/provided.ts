declare module "vitest" {
  export interface ProvidedContext {
    tenazAdminUrl: string;
    tenazTemplateDatabase: string;
  }
}

export {};
